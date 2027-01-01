"""Consolidated multi-detector ClickHouse queries for High-Scale Insights.

Detections that share the same table, time range, and rollup shape or grouping dimension are
executed in a single ClickHouse scan (via ``GROUP BY`` or ``GROUP BY GROUPING SETS``) and then
partitioned into the exact per-detector row tuples expected by ``shape_insight_card_from_rows``.
When only one member of a batch is enabled for a service, the evaluator falls back to that
detection's standalone query in ``sql_queries.py``.
"""

from __future__ import annotations

import ipaddress
import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from backend.core import cache_state as _cache_state
from backend.core import json_compat
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.clickhouse.params import _parameter
from backend.core.insight_definitions import insight_result_limit
from backend.core.sql_validator import escape_sql_literal
from backend.high_scale._common import (
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    clickhouse_string_literal,
    visible_fact_clauses,
)
from backend.high_scale.capture import capture_mask
from backend.repositories.insights.shaping import AUTH_PATHS, BOT_UA_TOKENS

from .rollup import (
    _rollup_hour_sample_clause_and_weight,
    _scoped_effective_rollup_branches,
    _to_rollup,
    rollup_needed_columns,
)
from .sql_queries import (
    _BEACON_MODE,
    _CACHEABLE,
    _HIT,
    _P95,
    COLUMNS,
    UNCOVERED_WINDOW_EXACT_MAX_ROWS,
    BaselineSamplePlan,
    _column_expr,
    _format_sample_weight_num,
    _pk_range_or_expr,
    _pk_range_windows,
    _sample_weight_sql,
    _uncovered_spans,
    baseline_sample_stride,
    beaconing_trailing_subwindow_s,
    build_pk_time_sample_clause,
    format_sample_weight_scale,
    split_visible_fact_clauses,
    to_utc_epoch_s,
    trailing_subwindow_seconds,
    window_sample_stride,
)

QuerySource = Literal["fact", "mixed"]


def _int(value: Any) -> int:
    return int(value or 0)


def _float(value: Any) -> float:
    return float(value or 0.0)


def _opt_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _parse_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(str(value).strip())
    except ValueError:
        return None


_CANDIDATE_LIMIT = 500
_URL_PERF_CANDIDATE_LIMIT = 2000
_LATENCY_DIM_CANDIDATE_LIMIT = 2000
_LATENCY_DIM_LITERAL_CAP = 32
_IP_OUTLIER_CANDIDATE_LIMIT = 20000
_IP_ABUSE_CANDIDATE_LIMIT = 2000
_FP_SPREAD_CANDIDATE_LIMIT = 2000
_CANDIDATE_JSON_MAX_WIRE_BYTES = 61_440  # 60 KiB per param_* field (under 128 KiB http_max_field_value_size)
_CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES = 262_144  # 256 KiB total across chunks (SQL text stays tiny)
_BOT_UA_TOKENS_LOWER = tuple(dict.fromkeys(t.lower() for t in BOT_UA_TOKENS))
_MINIMAL_BOT_UA_TOKENS: tuple[str, ...] = tuple(
    t for t in _BOT_UA_TOKENS_LOWER if not any(o != t and o in t for o in _BOT_UA_TOKENS_LOWER)
)
_BOT_UA_NEEDLES_SQL = "[" + ", ".join(clickhouse_string_literal(t) for t in _MINIMAL_BOT_UA_TOKENS) + "]"


def _url_cache_class_sql(column: str) -> str:
    # Classify normalized cache state once per row (1=hit, 2=cacheable non-hit, 3=pass, 0=other).
    hit_terms, cacheable_terms = _cache_state._ratio_terms("hit_ratio")
    non_hit_cacheable = tuple(o for o in cacheable_terms if o not in hit_terms)
    class_outcomes = ((1, set(hit_terms)), (2, set(non_hit_cacheable)), (3, {"pass"}))
    if any(outcome in wanted for _, wanted in class_outcomes for outcome, _ in _cache_state._BASE_PREFIXES.values()):
        raise ValueError("url_cache single-pass classifier requires exact cache base states")
    keys: list[str] = []
    vals: list[int] = []
    for state, (outcome, _) in _cache_state._BASE_STATES.items():
        for code, wanted in class_outcomes:
            if outcome in wanted:
                keys.append(f"'{escape_sql_literal(state)}'")
                vals.append(code)
                break
    return f"transform({_cache_state.ch_base_state(column)}, [{', '.join(keys)}], [{', '.join(map(str, vals))}], toUInt8(0))"


_URL_CACHE_CLASS_SQL = _url_cache_class_sql("cache")


def _build_window_prune_cte(
    cte_name: str,
    *,
    table: str,
    rollup_shape: str,
    use_w_rollup: bool,
    w_spans: list[tuple[datetime, datetime]],
    window_rollup_span: tuple[datetime, datetime] | None,
    window_settled_hours: Sequence[tuple[int, int]] | None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None,
    uncovered_window_rows: float | None,
    w_stride: int,
    window_start: datetime,
    window_end: datetime,
    filter_clause: str,
    raw_select: str,
    raw_extra_where: str,
    rollup_select: str,
    rollup_columns: Sequence[str],
    rollup_extra_where: str,
    group_by: str,
    having_threshold: str,
) -> str:
    pk_scope, _ = split_visible_fact_clauses("request", table=table)
    if not use_w_rollup:
        w_sample_clause = build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        w_weight = (
            f"toFloat64({w_stride}) * ({_sample_weight_sql(table)})" if w_stride > 1 else _sample_weight_sql(table)
        )
        where_parts = ([f"({filter_clause})"] if filter_clause else []) + ([raw_extra_where] if raw_extra_where else [])
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        return (
            f"{cte_name} AS (SELECT {raw_select} FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}{where_sql} "
            f"GROUP BY {group_by} HAVING sum({w_weight}) >= {having_threshold})"
        )

    w_ts = to_utc_epoch_s(window_start)
    e_ts = to_utc_epoch_s(window_end)
    w_spans_sec = [(to_utc_epoch_s(s), to_utc_epoch_s(e)) for s, e in w_spans]
    w_uncovered_spans = _uncovered_spans(w_ts, e_ts, None, exclude_spans=w_spans)
    eff_w_sample = w_stride
    uncovered_w_s = sum(hi - lo for lo, hi in w_uncovered_spans)
    # Match _base_cte's exact partial-boundary rule so uncovered window rows use identical sampling.
    if uncovered_w_s <= 7200 and (
        uncovered_window_rows is None or uncovered_window_rows <= UNCOVERED_WINDOW_EXACT_MAX_ROWS
    ):
        eff_w_sample = 1
    w_extra_pre = (
        f" AND {_pk_range_or_expr(w_spans_sec, column='bucket_start')}"
        if len(w_spans_sec) > 1 and not window_settled_hours
        else ""
    )
    w_settled_sql, w_unsettled_sql, _ = _scoped_effective_rollup_branches(
        rollup_shape,
        "w_rollup_start",
        "w_rollup_end",
        columns=rollup_columns,
        extra_prewhere=w_extra_pre,
        extra_where=rollup_extra_where,
        settled_hours=window_settled_hours,
        unsettled_spans=window_unsettled_spans,
        include_batch_fence=False,
    )
    branches: list[str] = []
    if w_settled_sql:
        branches.append(f"SELECT {rollup_select}, request_count AS _ww FROM ({w_settled_sql}) AS eff")
    if w_unsettled_sql:
        branches.append(f"SELECT {rollup_select}, request_count AS _ww FROM ({w_unsettled_sql}) AS eff")
    if w_uncovered_spans:
        w_sample_clause = build_pk_time_sample_clause(
            w_stride=eff_w_sample,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
            window_rollup_span=w_spans[0] if len(w_spans) == 1 else None,
            window_rollup_spans=w_spans if len(w_spans) > 1 else None,
        )
        w_weight = (
            f"toFloat64({eff_w_sample}) * ({_sample_weight_sql(table)})"
            if eff_w_sample > 1
            else _sample_weight_sql(table)
        )
        raw_where_sql = f" WHERE {raw_extra_where}" if raw_extra_where else ""
        branches.append(
            f"SELECT {raw_select}, {w_weight} AS _ww FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}{raw_where_sql}"
        )
    union_sql = " UNION ALL ".join(branches)
    return (
        f"{cte_name} AS (SELECT {group_by} FROM ({union_sql}) "
        f"GROUP BY {group_by} HAVING sum(_ww) >= {having_threshold})"
    )


_baseline_sample_stride = baseline_sample_stride
_window_sample_stride = window_sample_stride


def _json_array_wire_bytes(values: Sequence[Any]) -> int:
    total = 2
    for idx, val in enumerate(values):
        if idx:
            total += 1
        total += len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8"))
    return total


def _json_zip_wire_bytes(rows: Sequence[tuple[Any, ...]]) -> int:
    if not rows:
        return 0
    total = 2 * len(rows[0])
    for idx, row in enumerate(rows):
        for val in row:
            if idx:
                total += 1
            total += len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8"))
    return total


def _single_window_branches(
    *,
    table: str,
    rollup_shape: str,
    filter_clause: str,
    w_spans: list[tuple[datetime, datetime]],
    window_settled_hours: Sequence[tuple[int, int]] | None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None,
    uncovered_window_rows: float | None,
    w_stride: int,
    window_start: datetime,
    window_end: datetime,
    raw_select: str,
    rollup_select: str,
    rollup_columns: Sequence[str],
    raw_extra_where: str = "",
    rollup_extra_where: str = "",
) -> tuple[list[tuple[str, Literal["raw", "w_rollup"]]], QuerySource]:
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    use_w_rollup = bool(w_spans and not filter_clause)
    if not use_w_rollup:
        w_sample_clause = build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        w_weight = (
            f"(toFloat64({w_stride})) * ({_sample_weight_sql(table)})" if w_stride > 1 else _sample_weight_sql(table)
        )
        where_parts = (
            ([batch_fence] if batch_fence else [])
            + ([f"({filter_clause})"] if filter_clause else [])
            + ([raw_extra_where] if raw_extra_where else [])
        )
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        raw = (
            f"SELECT {raw_select}, {w_weight} AS n FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}{where_sql}"
        )
        return [(raw, "raw")], "fact"

    w_ts = to_utc_epoch_s(window_start)
    e_ts = to_utc_epoch_s(window_end)
    w_spans_sec = [(to_utc_epoch_s(s), to_utc_epoch_s(e)) for s, e in w_spans]
    w_uncovered_spans = _uncovered_spans(w_ts, e_ts, None, exclude_spans=w_spans)
    eff_w_sample = w_stride
    uncovered_w_s = sum(hi - lo for lo, hi in w_uncovered_spans)
    # Match _base_cte's partial-boundary rule so uncovered window rows use identical sampling.
    if uncovered_w_s <= 7200 and (
        uncovered_window_rows is None or uncovered_window_rows <= UNCOVERED_WINDOW_EXACT_MAX_ROWS
    ):
        eff_w_sample = 1
    w_extra_pre = (
        f" AND {_pk_range_or_expr(w_spans_sec, column='bucket_start')}"
        if len(w_spans_sec) > 1 and not window_settled_hours
        else ""
    )
    w_settled_sql, w_unsettled_sql, _ = _scoped_effective_rollup_branches(
        rollup_shape,
        "w_rollup_start",
        "w_rollup_end",
        columns=rollup_columns,
        extra_prewhere=w_extra_pre,
        extra_where=rollup_extra_where,
        settled_hours=window_settled_hours,
        unsettled_spans=window_unsettled_spans,
        include_batch_fence=True,
    )
    branches: list[tuple[str, Literal["raw", "w_rollup"]]] = []
    if w_uncovered_spans:
        w_sample_clause = build_pk_time_sample_clause(
            w_stride=eff_w_sample,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
            window_rollup_span=w_spans[0] if len(w_spans) == 1 else None,
            window_rollup_spans=w_spans if len(w_spans) > 1 else None,
        )
        w_weight = (
            f"(toFloat64({eff_w_sample})) * ({_sample_weight_sql(table)})"
            if eff_w_sample > 1
            else _sample_weight_sql(table)
        )
        raw_where_parts = ([batch_fence] if batch_fence else []) + ([raw_extra_where] if raw_extra_where else [])
        raw_where_sql = f" WHERE {' AND '.join(raw_where_parts)}" if raw_where_parts else ""
        branches.append(
            (
                f"SELECT {raw_select}, {w_weight} AS n FROM {table} PREWHERE {pk_scope} "
                "AND event_timestamp >= {window_start:DateTime64(3)} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}{raw_where_sql}",
                "raw",
            )
        )
    if w_unsettled_sql:
        branches.append((f"SELECT {rollup_select}, request_count AS n FROM ({w_unsettled_sql}) AS eff", "w_rollup"))
    if w_settled_sql:
        branches.append((f"SELECT {rollup_select}, request_count AS n FROM ({w_settled_sql}) AS eff", "w_rollup"))
    return branches, "mixed"


def _baseline_only_branches(
    *,
    table: str,
    rollup_shape: str,
    filter_clause: str,
    rollup_span: tuple[datetime, datetime] | None,
    b_spans: list[tuple[datetime, datetime]],
    settled_hours: Sequence[tuple[int, int]] | None,
    unsettled_spans: Sequence[tuple[int, int]] | None,
    b_stride: int,
    baseline_start: datetime,
    window_start: datetime,
    baseline_sample_plan: BaselineSamplePlan | None,
    raw_select: str,
    rollup_select: str,
    rollup_columns: Sequence[str],
    raw_key_prewhere: str,
    rollup_key_prewhere: str,
    raw_extra_where: str = "",
    rollup_extra_where: str = "",
) -> tuple[list[tuple[str, Literal["raw", "b_rollup"]]], QuerySource]:
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    use_b_rollup = bool(b_spans and not filter_clause)
    eff_b_plan = baseline_sample_plan
    b_sample = b_stride if eff_b_plan is None else 1
    b_weight = eff_b_plan[1] if eff_b_plan is not None else float(b_sample)
    raw_n = (
        f"(toFloat64({_format_sample_weight_num(b_weight)})) * ({_sample_weight_sql(table)})"
        if b_weight > 1.0
        else _sample_weight_sql(table)
    )
    if not use_b_rollup:
        b_sample_clause = build_pk_time_sample_clause(
            b_stride=b_stride,
            w_stride=1,
            window_only=False,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_start,
            baseline_sample_plan=eff_b_plan,
        )
        where_parts = (
            ([batch_fence] if batch_fence else [])
            + ([f"({filter_clause})"] if filter_clause else [])
            + ([raw_extra_where] if raw_extra_where else [])
        )
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        raw = (
            f"SELECT {raw_select}, {raw_n} AS n FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_sample_clause} "
            f"AND ({raw_key_prewhere}){where_sql}"
        )
        return [(raw, "raw")], "fact"

    b_ts = to_utc_epoch_s(baseline_start)
    w_ts = to_utc_epoch_s(window_start)
    b_spans_sec = [(to_utc_epoch_s(s), to_utc_epoch_s(e)) for s, e in b_spans]
    b_uncovered_spans = _uncovered_spans(b_ts, w_ts, None, exclude_spans=b_spans)
    b_extra_pre = (
        f" AND {_pk_range_or_expr(b_spans_sec, column='bucket_start')}"
        if len(b_spans_sec) > 1 and not settled_hours
        else ""
    )
    b_settled_sql, b_unsettled_sql, _ = _scoped_effective_rollup_branches(
        rollup_shape,
        "rollup_start",
        "rollup_end",
        columns=rollup_columns,
        extra_prewhere=b_extra_pre,
        table_extra_prewhere=f" AND {rollup_key_prewhere}",
        extra_where=rollup_extra_where,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        include_batch_fence=True,
    )
    branches: list[tuple[str, Literal["raw", "b_rollup"]]] = []
    # build_baseline_sample_plan returns ((), 1.0) for stride <= 1 (unsampled), not only empty uncovered spans.
    skip_empty_raw = b_stride > 1 and eff_b_plan is not None and not eff_b_plan[0]
    if b_uncovered_spans and not skip_empty_raw:
        exclude_clause = (
            f" AND NOT ({_pk_range_or_expr(b_spans_sec)})"
            if len(b_spans_sec) > 1
            else " AND (event_timestamp < {rollup_start:DateTime64(3)} OR event_timestamp >= {rollup_end:DateTime64(3)})"
        )
        raw_b_plan = None if (b_stride <= 1 and eff_b_plan is not None and not eff_b_plan[0]) else eff_b_plan
        b_sample_clause = build_pk_time_sample_clause(
            b_stride=b_stride,
            w_stride=1,
            window_only=False,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_start,
            rollup_span=rollup_span if len(b_spans) <= 1 else None,
            rollup_spans=b_spans if len(b_spans) > 1 else None,
            baseline_sample_plan=raw_b_plan,
        )
        raw_where_parts = ([batch_fence] if batch_fence else []) + ([raw_extra_where] if raw_extra_where else [])
        raw_where_sql = f" WHERE {' AND '.join(raw_where_parts)}" if raw_where_parts else ""
        branches.append(
            (
                f"SELECT {raw_select}, {raw_n} AS n FROM {table} PREWHERE {pk_scope} "
                "AND event_timestamp >= {baseline_start:DateTime64(3)} "
                f"AND event_timestamp < {{window_start:DateTime64(3)}}{exclude_clause}{b_sample_clause} "
                f"AND ({raw_key_prewhere}){raw_where_sql}",
                "raw",
            )
        )
    if b_unsettled_sql:
        branches.append((f"SELECT {rollup_select}, request_count AS n FROM ({b_unsettled_sql}) AS eff", "b_rollup"))
    if b_settled_sql:
        branches.append((f"SELECT {rollup_select}, request_count AS n FROM ({b_settled_sql}) AS eff", "b_rollup"))
    return branches, "mixed"


def _chunked_json_array_sql(
    values: list[Any],
    prefix: str,
    candidate_params: dict[str, Any] | None,
    *,
    ch_type: str = "String",
) -> str:
    chunks: list[list[Any]] = []
    chunk: list[Any] = []
    chunk_wire = 2
    for val in values:
        item_wire = len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8"))
        sep = 1 if chunk else 0
        if chunk and chunk_wire + sep + item_wire > _CANDIDATE_JSON_MAX_WIRE_BYTES:
            chunks.append(chunk)
            chunk = [val]
            chunk_wire = 2 + item_wire
        else:
            chunk.append(val)
            chunk_wire += sep + item_wire
    if chunk:
        chunks.append(chunk)

    exprs: list[str] = []
    for idx, ch in enumerate(chunks):
        pname = f"{prefix}_{idx}"
        if candidate_params is not None:
            candidate_params[pname] = json_compat.dumps(ch).decode("utf-8")
        exprs.append(f"JSONExtract({{{pname}:String}}, 'Array({ch_type})')")
    return exprs[0] if len(exprs) == 1 else f"arrayConcat({', '.join(exprs)})"


def _chunked_json_zip_sql(
    rows: list[tuple[Any, ...]],
    prefix: str,
    candidate_params: dict[str, Any] | None,
    *,
    ch_types: tuple[str, ...],
) -> str:
    chunks: list[list[tuple[Any, ...]]] = []
    chunk: list[tuple[Any, ...]] = []
    chunk_wire = 2 * len(ch_types)
    for row in rows:
        item_wire = sum(
            len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8")) + (1 if chunk else 0) for val in row
        )
        if chunk and chunk_wire + item_wire > _CANDIDATE_JSON_MAX_WIRE_BYTES:
            chunks.append(chunk)
            chunk = [row]
            chunk_wire = 2 * len(ch_types) + sum(
                len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8")) for val in row
            )
        else:
            chunk.append(row)
            chunk_wire += item_wire
    if chunk:
        chunks.append(chunk)

    zip_exprs: list[str] = []
    for idx, ch in enumerate(chunks):
        col_exprs: list[str] = []
        for col_idx, ch_type in enumerate(ch_types):
            pname = f"{prefix}_c{col_idx}_{idx}"
            if candidate_params is not None:
                candidate_params[pname] = json_compat.dumps([r[col_idx] for r in ch]).decode("utf-8")
            col_exprs.append(f"JSONExtract({{{pname}:String}}, 'Array({ch_type})')")
        zip_exprs.append(f"arrayZip({', '.join(col_exprs)})")
    return zip_exprs[0] if len(zip_exprs) == 1 else f"arrayConcat({', '.join(zip_exprs)})"


def _uint_candidate_values(values: list[str], *, max_val: int) -> list[int]:
    out: list[int] = []
    seen: set[int] = set()
    for val in values:
        parsed = _parse_int(val)
        if parsed is not None and 0 <= parsed <= max_val and parsed not in seen:
            seen.add(parsed)
            out.append(parsed)
    return out


def _uint_candidate_in_clause(
    col_expr: str,
    values: list[str],
    prefix: str,
    candidate_params: dict[str, Any] | None,
    *,
    ch_type: str,
    max_val: int,
) -> str:
    ints = _uint_candidate_values(values, max_val=max_val)
    if not ints:
        return "0 = 1"
    arr_sql = _chunked_json_array_sql(ints, prefix, candidate_params, ch_type=ch_type)
    return f"{col_expr} IN {arr_sql}"


def _baseline_weight_and_scale(
    baseline_hours: float,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[int, float, str]:
    if baseline_sample_plan is not None:
        b_weight = baseline_sample_plan[1]
        return 1, b_weight, format_sample_weight_scale(b_weight)
    b_stride = _baseline_sample_stride(baseline_hours)
    return b_stride, float(b_stride), (f" * {b_stride}" if b_stride > 1 else "")


def _baseline_pk_sample_clause(
    baseline_hours: float,
    baseline_start: datetime | None,
    window_start: datetime | None,
    *,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[float, str, str]:
    if baseline_sample_plan is not None:
        b_windows = list(baseline_sample_plan[0])
        b_weight = baseline_sample_plan[1]
        b_scale = format_sample_weight_scale(b_weight)
        if not b_windows:
            return b_weight, b_scale, ""
        if (
            b_weight <= 1.0
            and baseline_start is not None
            and window_start is not None
            and b_windows == _uncovered_spans(to_utc_epoch_s(baseline_start), to_utc_epoch_s(window_start), None)
        ):
            return 1.0, "", ""
        return b_weight, b_scale, f" AND {_pk_range_or_expr(b_windows)}"
    b_stride = _baseline_sample_stride(baseline_hours)
    b_scale = f" * {b_stride}" if b_stride > 1 else ""
    if b_stride <= 1:
        return 1, "", ""
    if baseline_start is not None and window_start is not None:
        b_windows = _pk_range_windows(to_utc_epoch_s(baseline_start), to_utc_epoch_s(window_start), b_stride)
        return b_stride, b_scale, (f" AND {_pk_range_or_expr(b_windows)}" if b_windows else "")
    return b_stride, b_scale, f" AND intDiv(toUnixTimestamp(event_timestamp), 300) % {b_stride} = 0"


def _candidate_in_clause(
    col_expr: str,
    values: list[str],
    prefix: str,
    candidate_params: dict[str, Any] | None,
) -> str:
    if not values:
        return "0 = 1"
    return f"{col_expr} IN {_chunked_json_array_sql(values, prefix, candidate_params, ch_type='String')}"


def _canonicalize_ipv6_candidate(value: str) -> str | None:
    try:
        addr = ipaddress.ip_address(value)
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.scope_id is not None:
            return None
        if addr.ipv4_mapped is not None:
            return str(addr.ipv4_mapped)
    return str(addr)


def _ip_v6_in_subquery(arr_sql: str, *, parse_ipv6: bool = False) -> str:
    # Subquery materializes one constant Set; inline arrayFilter(arrayMap(toIPv6OrNull, ...)) rebuilds per block.
    elems = f"arrayMap(x -> toIPv6(x), {arr_sql})" if parse_ipv6 else arr_sql
    return f"client_ip IN (SELECT arrayJoin({elems}))"


# Constant-folded via toIPv6 so byte order matches reinterpretAsUInt128 on any host endianness.
_V4_MAPPED_MASK_SQL = "reinterpretAsUInt128(reinterpretAsFixedString(toIPv6('ffff:ffff:ffff:ffff:ffff:ffff::')))"
_V4_MAPPED_PREFIX_SQL = "reinterpretAsUInt128(reinterpretAsFixedString(toIPv6('::ffff:0.0.0.0')))"


def _v2_nonnull_ip_hash_str_sql(expr: str) -> str:
    ip128 = f"reinterpretAsUInt128(reinterpretAsFixedString({expr}))"
    return (
        f"if(bitAnd({ip128}, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}, "
        f"IPv4NumToString(toUInt32(byteSwap({ip128}))), IPv6NumToString({expr}))"
    )


def _v2_nonnull_ip_format_sql(expr: str) -> str:
    # Format native non-null IPv6 keys back to the canonical v1/v2 IP string only after GROUP BY/LIMIT.
    return REQUEST_FACTS_V2_CLIENT_IP_SQL.replace("ifNull(IPv6NumToString(client_ip), '')", f"IPv6NumToString({expr})")


def _ip_candidate_in_clause(
    values: list[str],
    prefix: str,
    candidate_params: dict[str, Any] | None,
    *,
    is_v2: bool = False,
) -> str:
    if not is_v2:
        return _candidate_in_clause("client_ip", values, prefix, candidate_params)
    valid = list(dict.fromkeys(c for v in values if (c := _canonicalize_ipv6_candidate(v)) is not None))
    if not valid:
        return "0 = 1"
    arr_sql = _chunked_json_array_sql(valid, prefix, candidate_params, ch_type="String")
    return _ip_v6_in_subquery(arr_sql, parse_ipv6=True)


def _pk_time_sample_clause_with_window_plan(
    *,
    b_stride: int,
    window_only: bool,
    baseline_start: datetime | None,
    window_start: datetime | None,
    window_end: datetime | None,
    rollup_span: tuple[datetime, datetime] | None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None,
    baseline_sample_plan: BaselineSamplePlan | None,
    window_sample_plan: BaselineSamplePlan,
) -> str:
    w_windows = list(window_sample_plan[0])
    if not w_windows:
        return build_pk_time_sample_clause(
            b_stride=b_stride,
            w_stride=1,
            window_only=window_only,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            rollup_span=rollup_span,
            rollup_spans=rollup_spans,
            baseline_sample_plan=baseline_sample_plan,
        )
    if window_only:
        return f" AND {_pk_range_or_expr(w_windows)}"
    has_b_rollup = rollup_span is not None or bool(rollup_spans)
    b_windows: list[tuple[int, int]] = []
    if baseline_sample_plan is not None and baseline_sample_plan[0]:
        b_windows = list(baseline_sample_plan[0])
    elif baseline_sample_plan is not None and has_b_rollup:
        return f" AND {_pk_range_or_expr(w_windows)}"
    elif baseline_start is not None and window_start is not None:
        b_uncov = _uncovered_spans(
            to_utc_epoch_s(baseline_start),
            to_utc_epoch_s(window_start),
            rollup_span,
            exclude_spans=rollup_spans,
        )
        if b_stride > 1 and baseline_sample_plan is None:
            for lo, hi in b_uncov:
                b_windows.extend(_pk_range_windows(lo, hi, b_stride))
        else:
            b_windows = b_uncov
    else:
        b_cond = (
            "(event_timestamp < {window_start:DateTime64(3)} "
            f"AND intDiv(toUnixTimestamp(event_timestamp), 300) % {b_stride} = 0)"
            if b_stride > 1 and baseline_sample_plan is None
            else "event_timestamp < {window_start:DateTime64(3)}"
        )
        return f" AND ({b_cond} OR {_pk_range_or_expr(w_windows)})"
    return f" AND {_pk_range_or_expr(b_windows + w_windows)}"


def _base_cte(
    name: str,
    projections: list[tuple[str, str]],
    *,
    rollup_shape: str | None = None,
    rollup_span: tuple[datetime, datetime] | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    rollup_projections: list[tuple[str, str]] | None = None,
    window_only: bool = False,
    row_filter: str = "",
    prewhere_clause: str = "",
    filter_clause: str = "",
    weighted: bool = False,
    baseline_sample_stride: int = 1,
    window_sample_stride: int = 1,
    sample_rollup_hours: bool = False,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    cte_name: str = "base",
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    window_sample_plan: BaselineSamplePlan | None = None,
    uncovered_window_rows: float | None = None,
    branch_wrapper: Callable[[str, Literal["raw", "b_rollup", "w_rollup"]], str] | None = None,
    prewhere_first: bool = False,
    split_batch_fence: bool = False,
    ctes: Sequence[str] = (),
    rollup_extra_where: str = "",
    raw_extra_where: str = "",
) -> tuple[str, QuerySource]:
    target = request_facts_read_table() if table is None else table
    fact_scope = " AND ".join(visible_fact_clauses("request", table=target))
    rf = f" AND ({row_filter})" if row_filter else ""
    extra_where_parts: list[str] = []
    if filter_clause:
        extra_where_parts.append(f"({filter_clause})")
    if row_filter:
        extra_where_parts.append(f"({row_filter})")
    if raw_extra_where:
        extra_where_parts.append(f"({raw_extra_where})")
    raw_where = f" WHERE {' AND '.join(extra_where_parts)}" if extra_where_parts else ""
    cte_prefix = f"{', '.join(ctes)}, " if ctes else ""
    raw_proj = ", ".join(f"{expr} AS {alias}" for alias, expr in projections)
    eff_b_plan = None if window_only else baseline_sample_plan
    b_sample = baseline_sample_stride if (not window_only and eff_b_plan is None) else 1
    b_spans = list(rollup_spans) if rollup_spans else ([rollup_span] if rollup_span is not None else [])
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    use_b_rollup = bool(rollup_shape and b_spans and not filter_clause and not window_only)
    use_w_rollup = bool(rollup_shape and w_spans and not filter_clause and not window_only)
    use_mixed_rollup = use_b_rollup or use_w_rollup
    eff_w_plan = window_sample_plan if (window_sample_plan is not None and not use_w_rollup) else None
    w_sample = 1 if eff_w_plan is not None else window_sample_stride
    if eff_w_plan is None and use_w_rollup and window_start is not None and window_end is not None:
        w_ts = to_utc_epoch_s(window_start)
        e_ts = to_utc_epoch_s(window_end)
        uncovered_w_s = sum(hi - lo for lo, hi in _uncovered_spans(w_ts, e_ts, None, exclude_spans=w_spans))
        # Read partial boundary hours (<= 2h total) exact only when uncovered volume stays small.
        if uncovered_w_s <= 7200 and (
            uncovered_window_rows is None or uncovered_window_rows <= UNCOVERED_WINDOW_EXACT_MAX_ROWS
        ):
            w_sample = 1
    if eff_w_plan is not None:
        baseline_sample = _pk_time_sample_clause_with_window_plan(
            b_stride=baseline_sample_stride if not window_only else 1,
            window_only=window_only,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            rollup_span=rollup_span if (use_b_rollup and len(b_spans) <= 1) else None,
            rollup_spans=b_spans if (use_b_rollup and len(b_spans) > 1) else None,
            baseline_sample_plan=eff_b_plan,
            window_sample_plan=eff_w_plan,
        )
    else:
        baseline_sample = build_pk_time_sample_clause(
            b_stride=baseline_sample_stride if not window_only else 1,
            w_stride=w_sample,
            window_only=window_only,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            rollup_span=rollup_span if (use_b_rollup and len(b_spans) <= 1) else None,
            rollup_spans=b_spans if (use_b_rollup and len(b_spans) > 1) else None,
            window_rollup_span=window_rollup_span if (use_w_rollup and len(w_spans) <= 1) else None,
            window_rollup_spans=w_spans if (use_w_rollup and len(w_spans) > 1) else None,
            baseline_sample_plan=eff_b_plan,
        )
    b_weight = eff_b_plan[1] if eff_b_plan is not None else float(b_sample)
    b_weight_active = b_weight > 1.0
    b_weight_sql = f"toFloat64({_format_sample_weight_num(b_weight)})"
    if w_sample > 1 and b_weight_active:
        stride_weight = f"if(event_timestamp < {{window_start:DateTime64(3)}}, {b_weight_sql}, toFloat64({w_sample}))"
    elif w_sample > 1 and window_only:
        stride_weight = f"toFloat64({w_sample})"
    elif w_sample > 1:
        stride_weight = f"if(event_timestamp >= {{window_start:DateTime64(3)}}, toFloat64({w_sample}), toFloat64(1))"
    elif b_weight_active:
        stride_weight = f"if(event_timestamp < {{window_start:DateTime64(3)}}, {b_weight_sql}, toFloat64(1))"
    else:
        stride_weight = "toFloat64(1)"
    raw_weight = f"({stride_weight}) * ({_sample_weight_sql(target)}) AS n"
    prewhere_extra = f" AND ({prewhere_clause})" if prewhere_clause else ""
    if use_mixed_rollup:
        r_projections = rollup_projections if rollup_projections is not None else projections
        rollup_proj = ", ".join(f"{_to_rollup(expr)} AS {alias}" for alias, expr in r_projections)
        exclude_clauses = []
        b_spans_sec = [(to_utc_epoch_s(s), to_utc_epoch_s(e)) for s, e in b_spans]
        w_spans_sec = [(to_utc_epoch_s(s), to_utc_epoch_s(e)) for s, e in w_spans]
        if use_b_rollup:
            exclude_clauses.append(
                f" AND NOT ({_pk_range_or_expr(b_spans_sec)})"
                if len(b_spans_sec) > 1
                else " AND (event_timestamp < {rollup_start:DateTime64(3)} OR event_timestamp >= {rollup_end:DateTime64(3)})"
            )
        if use_w_rollup:
            exclude_clauses.append(
                f" AND NOT ({_pk_range_or_expr(w_spans_sec)})"
                if len(w_spans_sec) > 1
                else " AND (event_timestamp < {w_rollup_start:DateTime64(3)} OR event_timestamp >= {w_rollup_end:DateTime64(3)})"
            )
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        rf_where = _to_rollup(rf).removeprefix(" AND ")
        rf_where_sql = f" WHERE {rf_where}" if rf_where else ""
        needed_cols = rollup_needed_columns(rollup_proj, rf_where)
        b_settled_sql = ""
        b_unsettled_sql = ""
        b_rollup_weight = "request_count AS n"
        if use_b_rollup and rollup_shape is not None:
            rollup_sample_clause, b_rollup_weight = _rollup_hour_sample_clause_and_weight(
                rollup_span,
                sampled=sample_rollup_hours and window_start is not None,
                baseline_hours=baseline_hours,
            )
            b_extra_pre = (
                f"{rollup_sample_clause} AND {_pk_range_or_expr(b_spans_sec, column='bucket_start')}"
                if len(b_spans_sec) > 1 and not settled_hours
                else rollup_sample_clause
            )
            b_settled_sql, b_unsettled_sql, _ = _scoped_effective_rollup_branches(
                rollup_shape,
                "rollup_start",
                "rollup_end",
                columns=needed_cols,
                extra_prewhere=b_extra_pre,
                extra_where=rollup_extra_where,
                settled_hours=settled_hours,
                unsettled_spans=unsettled_spans,
                include_batch_fence=True,
            )
        w_settled_sql = ""
        w_unsettled_sql = ""
        if use_w_rollup and rollup_shape is not None:
            w_extra_pre = (
                f" AND {_pk_range_or_expr(w_spans_sec, column='bucket_start')}"
                if len(w_spans_sec) > 1 and not window_settled_hours
                else ""
            )
            w_settled_sql, w_unsettled_sql, _ = _scoped_effective_rollup_branches(
                rollup_shape,
                "w_rollup_start",
                "w_rollup_end",
                columns=needed_cols,
                extra_prewhere=w_extra_pre,
                extra_where=rollup_extra_where,
                settled_hours=window_settled_hours,
                unsettled_spans=window_unsettled_spans,
                include_batch_fence=True,
            )
        raw_where_parts = ([batch_fence] if batch_fence else []) + extra_where_parts
        mixed_raw_where = f" WHERE {' AND '.join(raw_where_parts)}" if raw_where_parts else ""
        raw = (
            f"SELECT {raw_proj}, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w, {raw_weight} "
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
            "AND event_timestamp < {window_end:DateTime64(3)}"
            f"{''.join(exclude_clauses)}{baseline_sample}{prewhere_extra}"
            f"{mixed_raw_where}"
        )
        branches = [branch_wrapper(raw, "raw") if branch_wrapper is not None else raw]
        if b_unsettled_sql:
            b_unsettled_branch = (
                f"SELECT {rollup_proj}, toUInt8(1) AS is_b, toUInt8(0) AS is_w, {b_rollup_weight} "
                f"FROM ({b_unsettled_sql}) AS eff{rf_where_sql}"
            )
            branches.append(
                branch_wrapper(b_unsettled_branch, "b_rollup") if branch_wrapper is not None else b_unsettled_branch
            )
        if w_unsettled_sql:
            w_unsettled_branch = (
                f"SELECT {rollup_proj}, toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n "
                f"FROM ({w_unsettled_sql}) AS eff{rf_where_sql}"
            )
            branches.append(
                branch_wrapper(w_unsettled_branch, "w_rollup") if branch_wrapper is not None else w_unsettled_branch
            )
        if b_settled_sql:
            b_settled_branch = (
                f"SELECT {rollup_proj}, toUInt8(1) AS is_b, toUInt8(0) AS is_w, {b_rollup_weight} "
                f"FROM ({b_settled_sql}) AS eff{rf_where_sql}"
            )
            branches.append(
                branch_wrapper(b_settled_branch, "b_rollup") if branch_wrapper is not None else b_settled_branch
            )
        if w_settled_sql:
            w_settled_branch = (
                f"SELECT {rollup_proj}, toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n "
                f"FROM ({w_settled_sql}) AS eff{rf_where_sql}"
            )
            branches.append(
                branch_wrapper(w_settled_branch, "w_rollup") if branch_wrapper is not None else w_settled_branch
            )
        return f"/* insight:batch_{name} */ WITH {cte_prefix}base AS ({' UNION ALL '.join(branches)})", "mixed"

    lower = "{window_start:DateTime64(3)}" if window_only else "{baseline_start:DateTime64(3)}"
    weight_col = f", {raw_weight}" if (weighted or rollup_shape) else ""
    if prewhere_first and prewhere_clause:
        first_where_parts = [
            f"{fact_scope} AND event_timestamp >= {lower} AND event_timestamp < {{window_end:DateTime64(3)}}{baseline_sample}",
            *extra_where_parts,
        ]
        raw = (
            f"SELECT {raw_proj}, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w{weight_col} "
            f"FROM {target} PREWHERE {prewhere_clause} WHERE {' AND '.join(first_where_parts)}"
        )
    else:
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        split_where_parts = ([batch_fence] if batch_fence else []) + extra_where_parts
        split_where = f" WHERE {' AND '.join(split_where_parts)}" if split_where_parts else ""
        raw = (
            f"SELECT {raw_proj}, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w{weight_col} "
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{baseline_sample}{prewhere_extra}{split_where}"
        )
    raw_branch = branch_wrapper(raw, "raw") if branch_wrapper is not None else raw
    return f"/* insight:batch_{name} */ WITH {cte_prefix}{cte_name} AS ({raw_branch})", "fact"


def _window_from(
    *,
    filter_clause: str = "",
    row_filter: str = "",
    prewhere_clause: str = "",
    sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    table: str | None = None,
) -> str:
    """Window-only FROM/PREWHERE clause so IN-subquery pre-filters prune baseline partitions."""
    target = request_facts_read_table() if table is None else table
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    sample_clause = build_pk_time_sample_clause(
        w_stride=sample_stride,
        window_only=True,
        window_start=window_start,
        window_end=window_end,
    )
    prewhere_extra = f" AND ({prewhere_clause})" if prewhere_clause else ""
    extra: list[str] = []
    if batch_fence:
        extra.append(f"({batch_fence})")
    if filter_clause:
        extra.append(f"({filter_clause})")
    if row_filter:
        extra.append(f"({row_filter})")
    where = f" WHERE {' AND '.join(extra)}" if extra else ""
    return (
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{sample_clause}{prewhere_extra}{where}"
    )


def _share_spike_filter(
    rows: list[tuple[Any, int, int]],
    w_total: int,
    b_total: int,
    *,
    share_floor: float,
    min_w_cnt: int = 0,
    multiplier: float = 3.0,
    delta: float = 0.10,
    limit: int = 10,
    w_first: bool = False,
) -> list[tuple[Any, ...]]:
    if w_total <= 0:
        return []
    out: list[tuple[Any, ...]] = []
    for key, w_cnt, b_cnt in sorted(rows, key=lambda r: r[1], reverse=True):
        if w_cnt < min_w_cnt:
            continue
        w_share = w_cnt / w_total
        if w_share < share_floor:
            continue
        if b_total == 0 or w_share >= (b_cnt / b_total) * multiplier + delta:
            totals = (w_total, b_total) if w_first else (b_total, w_total)
            key_tuple = key if isinstance(key, tuple) else (key,)
            out.append((*key_tuple, w_cnt, b_cnt, *totals))
            if len(out) >= limit:
                break
    return out


def _build_misc(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    proj: list[tuple[str, str]] = []
    rollup_proj: list[tuple[str, str]] = []
    if "cache_hit_cliff" in active:
        proj.append(("cache", COLUMNS["cache"]))
        rollup_proj.append(("cache", COLUMNS["cache"]))
    if "http3_fallback" in active:
        proj.append(("transport", COLUMNS["transport"]))
        rollup_proj.append(("transport", COLUMNS["transport"]))
    if "origin_error_rate" in active:
        proj.append(("ost_str", "ifNull(toString(`_cf_ost`), '')" if is_v2 else "custom_fields['ost']"))
        rollup_proj.append(("ost_str", "custom_fields['ost']"))
    if "proxy_surge" in active:
        proj.append(("p_type", COLUMNS["p_type"]))
        rollup_proj.append(("p_type", COLUMNS["p_type"]))
    if "method_drift" in active:
        proj.append(("method", COLUMNS["method"]))
        rollup_proj.append(("method", COLUMNS["method"]))
    if "connection_type_mix" in active:
        proj.append(("c_type", COLUMNS["c_type"]))
        proj.append(("c_speed", COLUMNS["c_speed"]))
        rollup_proj.append(("c_type", COLUMNS["c_type"]))
        rollup_proj.append(("c_speed", COLUMNS["c_speed"]))

    b_stride = _baseline_sample_stride(baseline_hours)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    cte, source = _base_cte(
        "misc",
        proj,
        rollup_shape="misc",
        rollup_span=rollup_span,
        rollup_spans=rollup_spans,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        rollup_projections=rollup_proj,
        filter_clause=filter_clause,
        weighted=True,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_hours=baseline_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        uncovered_window_rows=uncovered_window_rows,
    )
    sets: list[str] = []
    if "cache_hit_cliff" in active or "http3_fallback" in active:
        sets.append("()")
    if "origin_error_rate" in active:
        sets.append("(ost_str)")
    if "proxy_surge" in active:
        sets.append("(p_type)")
    if "method_drift" in active:
        sets.append("(method)")
    if "connection_type_mix" in active:
        sets.append("(c_type, c_speed)")

    use_sets = len(sets) > 1 or sets != ["()"]
    g_ost = "grouping(ost_str)" if (use_sets and "origin_error_rate" in active) else "toUInt8(1)"
    g_p_type = "grouping(p_type)" if (use_sets and "proxy_surge" in active) else "toUInt8(1)"
    g_method = "grouping(method)" if (use_sets and "method_drift" in active) else "toUInt8(1)"
    g_c_type = "grouping(c_type)" if (use_sets and "connection_type_mix" in active) else "toUInt8(1)"

    sel = [
        f"{g_ost} AS g_ost",
        f"{g_p_type} AS g_p_type",
        f"{g_method} AS g_method",
        f"{g_c_type} AS g_c_type",
        "ost_str" if "origin_error_rate" in active else "'' AS ost_str",
        "p_type" if "proxy_surge" in active else "'' AS p_type",
        "method" if "method_drift" in active else "'' AS method",
        "c_type" if "connection_type_mix" in active else "'' AS c_type",
        "c_speed" if "connection_type_mix" in active else "'' AS c_speed",
        "sumIf(n, is_w) AS w_cnt",
        "sumIf(n, is_b) AS b_cnt",
    ]
    if "cache_hit_cliff" in active:
        sel.extend(
            [
                f"sumIf(n, is_w AND {_HIT}) AS w_hits",
                f"sumIf(n, is_w AND {_CACHEABLE}) AS w_cacheable",
                f"sumIf(n, is_b AND {_HIT}) AS b_hits",
                f"sumIf(n, is_b AND {_CACHEABLE}) AS b_cacheable",
            ]
        )
    else:
        sel.extend(
            [
                "toUInt64(0) AS w_hits",
                "toUInt64(0) AS w_cacheable",
                "toUInt64(0) AS b_hits",
                "toUInt64(0) AS b_cacheable",
            ]
        )
    if "http3_fallback" in active:
        sel.extend(
            [
                "sumIf(n, is_w AND transport != '' AND lower(transport) = 'quic') AS w_quic",
                "sumIf(n, is_w AND transport != '') AS w_transport_total",
                "sumIf(n, is_b AND transport != '' AND lower(transport) = 'quic') AS b_quic",
                "sumIf(n, is_b AND transport != '') AS b_transport_total",
            ]
        )
    else:
        sel.extend(
            [
                "toUInt64(0) AS w_quic",
                "toUInt64(0) AS w_transport_total",
                "toUInt64(0) AS b_quic",
                "toUInt64(0) AS b_transport_total",
            ]
        )

    group_clause = f" GROUP BY GROUPING SETS ({', '.join(sets)})" if use_sets else ""
    return f"{cte} SELECT {', '.join(sel)} FROM base{group_clause}", source


def _extract_misc(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    ost_rows: list[tuple[int, int, int]] = []
    p_type_rows: list[tuple[str, int, int]] = []
    method_rows: list[tuple[str, int, int]] = []
    conn_rows: list[tuple[tuple[str, str], int, int]] = []

    for r in rows:
        g_ost, g_p, g_m, g_c = (
            _int(r.get("g_ost")),
            _int(r.get("g_p_type")),
            _int(r.get("g_method")),
            _int(r.get("g_c_type")),
        )
        if g_ost == 1 and g_p == 1 and g_m == 1 and g_c == 1:
            if "cache_hit_cliff" in active:
                w_h, w_c, b_h, b_c = (
                    _int(r.get("w_hits")),
                    _int(r.get("w_cacheable")),
                    _int(r.get("b_hits")),
                    _int(r.get("b_cacheable")),
                )
                if w_c >= 100 and b_c >= 200 and (b_h / b_c) >= 0.40 and (w_h / w_c) <= (b_h / b_c) - 0.15:
                    out["cache_hit_cliff"].append((w_h, w_c, b_h, b_c))
            if "http3_fallback" in active:
                w_q, w_t, b_q, b_t = (
                    _int(r.get("w_quic")),
                    _int(r.get("w_transport_total")),
                    _int(r.get("b_quic")),
                    _int(r.get("b_transport_total")),
                )
                if w_t >= 100 and b_t >= 100 and (b_q / b_t) >= 0.30 and (w_q / w_t) <= (b_q / b_t) - 0.20:
                    out["http3_fallback"].append((w_q, w_t, b_q, b_t))
        elif g_ost == 0 and "origin_error_rate" in active:
            code = _parse_int(r.get("ost_str"))
            if code is not None:
                ost_rows.append((code, _int(r.get("w_cnt")), _int(r.get("b_cnt"))))
        elif g_p == 0 and "proxy_surge" in active:
            p_type_rows.append((str(r.get("p_type") or ""), _int(r.get("w_cnt")), _int(r.get("b_cnt"))))
        elif g_m == 0 and "method_drift" in active:
            method_rows.append((str(r.get("method") or ""), _int(r.get("w_cnt")), _int(r.get("b_cnt"))))
        elif g_c == 0 and "connection_type_mix" in active:
            c_type = str(r.get("c_type") or "")
            if c_type:
                conn_rows.append(((c_type, str(r.get("c_speed") or "")), _int(r.get("w_cnt")), _int(r.get("b_cnt"))))

    if "origin_error_rate" in active and ost_rows:
        w_tot = sum(w for _, w, _ in ost_rows)
        b_tot = sum(b for _, _, b in ost_rows)
        w_5xx = sum(w for code, w, _ in ost_rows if code >= 500)
        b_5xx = sum(b for code, _, b in ost_rows if code >= 500)
        if (
            w_tot > 0
            and b_tot > 0
            and (w_5xx * 100.0 / w_tot) >= 1.0
            and (w_5xx * 100.0 / w_tot) > (b_5xx * 100.0 / b_tot) * 2
        ):
            out["origin_error_rate"] = [
                (code, w, w_tot, b_tot, w_5xx, b_5xx) for code, w, _ in ost_rows if code >= 500 and w > 0
            ]

    if "proxy_surge" in active and p_type_rows:
        w_all = sum(w for _, w, _ in p_type_rows)
        b_all = sum(b for _, _, b in p_type_rows)
        w_proxy = sum(w for pt, w, _ in p_type_rows if pt)
        b_proxy = sum(b for pt, _, b in p_type_rows if pt)
        if w_all > 0 and b_all > 0:
            w_pct = w_proxy * 100.0 / w_all
            b_pct = b_proxy * 100.0 / b_all
            if w_pct >= 5.0 and w_pct >= b_pct * 2.0 + 5.0:
                out["proxy_surge"] = [(pt, w, b, w_all, b_all) for pt, w, b in p_type_rows if pt]

    if "method_drift" in active and method_rows:
        w_all = sum(w for _, w, _ in method_rows)
        b_all = sum(b for _, _, b in method_rows)
        eligible = [(m, w, b) for m, w, b in method_rows if m and m.upper() not in ("GET", "HEAD", "OPTIONS")]
        out["method_drift"] = _share_spike_filter(
            eligible, w_all, b_all, share_floor=0.10, min_w_cnt=20, multiplier=2.0, delta=0.05, limit=10, w_first=True
        )

    if "connection_type_mix" in active and conn_rows:
        w_all = sum(w for _, w, _ in conn_rows)
        b_all = sum(b for _, _, b in conn_rows)
        out["connection_type_mix"] = _share_spike_filter(
            conn_rows, w_all, b_all, share_floor=0.15, min_w_cnt=20, multiplier=2.0, delta=0.05, limit=15, w_first=True
        )

    return out


def _geo_city_bound_sql(active: set[str]) -> str:
    if "new_city_traffic" in active:
        return "w_cnt >= 4.5"
    parts: list[str] = []
    if "city_error_spikes" in active:
        parts.append("(w_cnt >= 9.5 AND w_err >= w_cnt * (0.10 - 1e-9))")
    if "city_surges" in active:
        parts.append("w_cnt >= 19.5")
    return " OR ".join(parts) if parts else "0 = 1"


def _geo_city_survives(active: set[str], w_cnt: float, w_err: float) -> bool:
    if "new_city_traffic" in active and w_cnt >= 4.5:
        return True
    if "city_error_spikes" in active and w_cnt >= 9.5 and w_err >= w_cnt * (0.10 - 1e-9):
        return True
    return "city_surges" in active and w_cnt >= 19.5


def _build_geo_window(
    active: set[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime,
    window_end: datetime,
    row_sample_stride: int = 1,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    has_country = "new_country_traffic" in active
    city_ids = active & {"city_surges", "city_error_spikes", "new_city_traffic"}
    has_err = "city_error_spikes" in active
    group_cols = "country, city, region" if city_ids else "country"
    raw_parts = [f"{COLUMNS['country']} AS country"]
    rollup_parts = ["country"]
    rollup_cols = ["country", "request_count"]
    if city_ids:
        raw_parts.extend([f"{COLUMNS['city']} AS city", f"{COLUMNS['region']} AS region"])
        rollup_parts.extend(["cf_city AS city", "cf_region AS region"])
        rollup_cols.extend(["cf_city", "cf_region"])
    if has_err:
        raw_parts.append(f"{_column_expr('status', table)} AS status")
        rollup_parts.append(f"{_to_rollup(COLUMNS['status'])} AS status")
        rollup_cols.append("cf_status")

    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    branches, source = _single_window_branches(
        table=table,
        rollup_shape="geo",
        filter_clause=filter_clause,
        w_spans=w_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        uncovered_window_rows=uncovered_window_rows,
        w_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        raw_select=", ".join(raw_parts),
        rollup_select=", ".join(rollup_parts),
        rollup_columns=rollup_cols,
        raw_extra_where=f"{COLUMNS['city']} != ''" if (city_ids and not has_country) else "",
        rollup_extra_where="cf_city != ''" if (city_ids and not has_country) else "",
    )
    use_sets = has_country and bool(city_ids)
    g_city = "grouping(city)" if use_sets else ("toUInt8(0)" if city_ids else "toUInt8(1)")
    city_sel = "city, region" if city_ids else "'' AS city, '' AS region"
    group_by = (
        "GROUP BY GROUPING SETS ((country), (city, region, country))"
        if use_sets
        else ("GROUP BY city, region, country" if city_ids else "GROUP BY country")
    )
    having_parts: list[str] = []
    if has_country:
        having_parts.append("(g_city = 1 AND country != '' AND w_cnt >= 2.5)")
    if city_ids:
        having_parts.append(f"(g_city = 0 AND city != '' AND ({_geo_city_bound_sql(active)}))")
    having_sql = " OR ".join(having_parts) if having_parts else "0 = 1"

    if len(branches) == 1:
        err_agg = "sumIf(n, status >= 400) AS w_err" if has_err else "toFloat64(0) AS w_err"
        return (
            f"/* insight:batch_geo_window */ SELECT {g_city} AS g_city, country, {city_sel}, "
            f"sum(n) AS w_cnt, {err_agg} "
            f"FROM ({branches[0][0]}) {group_by} HAVING {having_sql}",
            source,
        )

    err_inner = ", sumIf(n, status >= 400) AS w_err" if has_err else ""
    err_outer = "sum(w_err) AS w_err" if has_err else "toFloat64(0) AS w_err"
    wrapped = [
        f"SELECT {group_cols}, sum(n) AS w_cnt{err_inner} FROM ({b_sql}) GROUP BY {group_cols}" for b_sql, _ in branches
    ]
    return (
        f"/* insight:batch_geo_window */ SELECT {g_city} AS g_city, country, {city_sel}, "
        f"sum(w_cnt) AS w_cnt, {err_outer} "
        f"FROM ({' UNION ALL '.join(wrapped)}) {group_by} HAVING {having_sql}",
        source,
    )


def _build_geo_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    rollup_span: tuple[datetime, datetime] | None = None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[tuple[str, dict[str, Any], QuerySource] | None, bool]:
    has_country = "new_country_traffic" in active
    city_ids = active & {"city_surges", "city_error_spikes", "new_city_traffic"}
    has_err = "city_error_spikes" in active
    countries: list[str] = []
    cities: list[tuple[str, str, str]] = []
    need_err = False
    for r in win_rows:
        g_city = _int(r.get("g_city"))
        country = str(r.get("country") or "")
        w_cnt = _float(r.get("w_cnt"))
        w_err = _float(r.get("w_err"))
        if g_city == 1:
            if has_country and country and w_cnt >= 2.5:
                countries.append(country)
        elif city_ids:
            city = str(r.get("city") or "")
            region = str(r.get("region") or "")
            if city and _geo_city_survives(active, w_cnt, w_err):
                cities.append((country, city, region))
                if has_err and w_cnt >= 9.5 and w_err >= w_cnt * (0.10 - 1e-9):
                    need_err = True
    countries = list(dict.fromkeys(countries))
    cities = list(dict.fromkeys(cities))
    if not countries and not cities:
        return None, False
    if baseline_start is None or window_start is None:
        return None, True
    if baseline_hours <= 0:
        return None, False

    all_countries = list(dict.fromkeys([*countries, *(co for co, _, _ in cities)]))
    if (
        _json_array_wire_bytes(all_countries) + (_json_zip_wire_bytes(cities) if cities else 0)
        > _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
    ):
        return None, True

    want_country = bool(countries)
    want_city = bool(cities)
    table = request_facts_read_table()
    params: dict[str, Any] = {}
    country_in = _candidate_in_clause(COLUMNS["country"], all_countries, "geo_b_ctry", params)
    city_zip = (
        _chunked_json_zip_sql(cities, "geo_b_city", params, ch_types=("String", "String", "String"))
        if want_city
        else ""
    )
    raw_parts = [f"{COLUMNS['country']} AS country"]
    rollup_parts = ["country"]
    rollup_cols = ["country", "request_count"]
    if want_city:
        raw_parts.extend([f"{COLUMNS['city']} AS city", f"{COLUMNS['region']} AS region"])
        rollup_parts.extend(["cf_city AS city", "cf_region AS region"])
        rollup_cols.extend(["cf_city", "cf_region"])
    if need_err:
        raw_parts.append(f"{_column_expr('status', table)} AS status")
        rollup_parts.append(f"{_to_rollup(COLUMNS['status'])} AS status")
        rollup_cols.append("cf_status")

    raw_extra_where = ""
    rollup_extra_where = ""
    if want_city and not want_country:
        raw_extra_where = (
            f"{COLUMNS['city']} != '' AND "
            f"({COLUMNS['country']}, {COLUMNS['city']}, {COLUMNS['region']}) IN (SELECT arrayJoin({city_zip}))"
        )
        rollup_extra_where = f"cf_city != '' AND (country, cf_city, cf_region) IN (SELECT arrayJoin({city_zip}))"

    b_spans = list(rollup_spans) if rollup_spans else ([rollup_span] if rollup_span is not None else [])
    branches, source = _baseline_only_branches(
        table=table,
        rollup_shape="geo",
        filter_clause=filter_clause,
        rollup_span=rollup_span,
        b_spans=b_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        b_stride=_baseline_sample_stride(baseline_hours),
        baseline_start=baseline_start,
        window_start=window_start,
        baseline_sample_plan=baseline_sample_plan,
        raw_select=", ".join(raw_parts),
        rollup_select=", ".join(rollup_parts),
        rollup_columns=rollup_cols,
        raw_key_prewhere=country_in,
        rollup_key_prewhere=country_in,
        raw_extra_where=raw_extra_where,
        rollup_extra_where=rollup_extra_where,
    )
    if not branches:
        return None, False

    if want_country and want_city:
        city_match = f"(country, city, region) IN (SELECT arrayJoin({city_zip}))"
        if len(branches) == 1:
            err_outer = "sumIf(n, status >= 400) AS b_err" if need_err else "toFloat64(0) AS b_err"
            err_col = ", status" if need_err else ""
            sql = (
                "/* insight:batch_geo_baseline */ SELECT grouping(city) AS g_city, country, city, region, "
                f"sum(n) AS b_cnt, {err_outer} "
                f"FROM (SELECT country, if(_m, city, '') AS city, if(_m, region, '') AS region, n{err_col} "
                f"FROM (SELECT country, city, region, ({city_match}) AS _m, n{err_col} FROM ({branches[0][0]}))) "
                "GROUP BY GROUPING SETS ((country), (city, region, country)) "
                "HAVING (g_city = 1 AND country != '' AND b_cnt > 0) OR (g_city = 0 AND city != '' AND b_cnt > 0)"
            )
            return (sql, params, source), False
        err_inner = ", sumIf(n, status >= 400) AS b_err" if need_err else ""
        err_outer = "sum(b_err) AS b_err" if need_err else "toFloat64(0) AS b_err"
        err_col = ", status" if need_err else ""
        wrapped = [
            f"SELECT country, _mc AS city, _mr AS region, b_cnt{', b_err' if need_err else ''} FROM ("
            "SELECT country, if(_m, city, '') AS _mc, if(_m, region, '') AS _mr, "
            f"sum(n) AS b_cnt{err_inner} "
            f"FROM (SELECT country, city, region, ({city_match}) AS _m, n{err_col} FROM ({b_sql})) "
            "GROUP BY country, _mc, _mr)"
            for b_sql, _ in branches
        ]
        sql = (
            "/* insight:batch_geo_baseline */ SELECT grouping(city) AS g_city, country, city, region, "
            f"sum(b_cnt) AS b_cnt, {err_outer} "
            f"FROM ({' UNION ALL '.join(wrapped)}) "
            "GROUP BY GROUPING SETS ((country), (city, region, country)) "
            "HAVING (g_city = 1 AND country != '' AND b_cnt > 0) OR (g_city = 0 AND city != '' AND b_cnt > 0)"
        )
        return (sql, params, source), False

    group_cols = "city, region, country" if want_city else "country"
    g_city_expr = "toUInt8(0)" if want_city else "toUInt8(1)"
    city_sel = "city, region" if want_city else "'' AS city, '' AS region"
    if len(branches) == 1:
        err_outer = "sumIf(n, status >= 400) AS b_err" if need_err else "toFloat64(0) AS b_err"
        sql = (
            f"/* insight:batch_geo_baseline */ SELECT {g_city_expr} AS g_city, country, {city_sel}, "
            f"sum(n) AS b_cnt, {err_outer} FROM ({branches[0][0]}) GROUP BY {group_cols} HAVING b_cnt > 0"
        )
        return (sql, params, source), False
    err_inner = ", sumIf(n, status >= 400) AS b_err" if need_err else ""
    err_outer = "sum(b_err) AS b_err" if need_err else "toFloat64(0) AS b_err"
    wrapped = [
        f"SELECT {group_cols}, sum(n) AS b_cnt{err_inner} FROM ({b_sql}) GROUP BY {group_cols}" for b_sql, _ in branches
    ]
    sql = (
        f"/* insight:batch_geo_baseline */ SELECT {g_city_expr} AS g_city, country, {city_sel}, "
        f"sum(b_cnt) AS b_cnt, {err_outer} FROM ({' UNION ALL '.join(wrapped)}) GROUP BY {group_cols} HAVING b_cnt > 0"
    )
    return (sql, params, source), False


def _merge_geo_phase2(
    active: set[str],
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
    *,
    window_hours: float,
    baseline_hours: float,
) -> list[dict[str, Any]]:
    base_country: dict[str, dict[str, Any]] = {}
    base_city: dict[tuple[str, str, str], dict[str, Any]] = {}
    for r in base_rows:
        if _int(r.get("g_city")) == 1:
            base_country[str(r.get("country") or "")] = r
        else:
            base_city[(str(r.get("country") or ""), str(r.get("city") or ""), str(r.get("region") or ""))] = r
    b_scale = max(baseline_hours, 1.0)
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        g_city = _int(w.get("g_city"))
        country = str(w.get("country") or "")
        w_cnt = _float(w.get("w_cnt"))
        w_err = _float(w.get("w_err"))
        if g_city == 1:
            if "new_country_traffic" in active and country and w_cnt >= 3:
                b = base_country.get(country)
                b_cnt = _float(b.get("b_cnt")) if b is not None else 0.0
                if b_cnt == 0:
                    merged.append(
                        {
                            "g_city": 1,
                            "country": country,
                            "city": "",
                            "region": "",
                            "w_cnt": w_cnt,
                            "b_cnt": b_cnt,
                            "w_err": w_err,
                            "b_err": 0.0,
                        }
                    )
            continue
        city = str(w.get("city") or "")
        region = str(w.get("region") or "")
        if not city:
            continue
        b = base_city.get((country, city, region))
        b_cnt = _float(b.get("b_cnt")) if b is not None else 0.0
        b_err = _float(b.get("b_err")) if b is not None else 0.0
        hit = False
        if "new_city_traffic" in active and w_cnt >= 5 and b_cnt == 0:
            hit = True
        if "city_surges" in active and w_cnt >= 20 and w_cnt > b_cnt / b_scale * window_hours * 3:
            hit = True
        if (
            "city_error_spikes" in active
            and w_cnt >= 10
            and (w_err / w_cnt) >= 0.10
            and (b_cnt < 50 or (w_err / w_cnt) >= (b_err / b_cnt) * 3 + 0.05)
        ):
            hit = True
        if hit:
            merged.append(
                {
                    "g_city": 0,
                    "country": country,
                    "city": city,
                    "region": region,
                    "w_cnt": w_cnt,
                    "b_cnt": b_cnt,
                    "w_err": w_err,
                    "b_err": b_err,
                }
            )
    return merged


def _build_geo(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    has_country = "new_country_traffic" in active
    city_ids = active & {"city_surges", "city_error_spikes", "new_city_traffic"}
    has_err = "city_error_spikes" in active
    group_cols = "country, city, region" if city_ids else "country"
    proj: list[tuple[str, str]] = [("country", COLUMNS["country"])]
    rollup_proj: list[tuple[str, str]] = [("country", COLUMNS["country"])]
    if city_ids:
        proj.extend([("city", COLUMNS["city"]), ("region", COLUMNS["region"])])
        rollup_proj.extend([("city", COLUMNS["city"]), ("region", COLUMNS["region"])])
    if has_err:
        proj.append(("status", _column_expr("status", table)))
        rollup_proj.append(("status", COLUMNS["status"]))

    def _wrap_geo_branch(branch_sql: str, kind: Literal["raw", "b_rollup", "w_rollup"]) -> str:
        # Collapse duplicate geo/status rows within each branch before UNION ALL and GROUPING SETS.
        if kind == "raw":
            cnt_aggs = "sumIf(n, is_w) AS w_cnt, sumIf(n, is_b) AS b_cnt"
            err_aggs = (
                ", sumIf(n, is_w AND status >= 400) AS w_err, sumIf(n, is_b AND status >= 400) AS b_err"
                if has_err
                else ""
            )
        elif kind == "b_rollup":
            cnt_aggs = "toFloat64(0) AS w_cnt, sum(n) AS b_cnt"
            err_aggs = ", toFloat64(0) AS w_err, sumIf(n, status >= 400) AS b_err" if has_err else ""
        else:
            cnt_aggs = "sum(n) AS w_cnt, toFloat64(0) AS b_cnt"
            err_aggs = ", sumIf(n, status >= 400) AS w_err, toFloat64(0) AS b_err" if has_err else ""
        return f"SELECT {group_cols}, {cnt_aggs}{err_aggs} FROM ({branch_sql}) GROUP BY {group_cols}"

    b_stride = _baseline_sample_stride(baseline_hours)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    use_w_rollup = bool(w_spans and not filter_clause)
    win_ctes: tuple[str, ...] = ()
    win_raw_where = ""
    win_rollup_where = ""
    if window_start is not None and window_end is not None:
        if has_country:
            # Every surviving country row needs w_cnt >= 3 and every city row needs w_cnt >= 5 >= 3.
            win_ctes = (
                _build_window_prune_cte(
                    "win_geo",
                    table=table,
                    rollup_shape="geo",
                    use_w_rollup=use_w_rollup,
                    w_spans=w_spans,
                    window_rollup_span=window_rollup_span,
                    window_settled_hours=window_settled_hours,
                    window_unsettled_spans=window_unsettled_spans,
                    uncovered_window_rows=uncovered_window_rows,
                    w_stride=w_stride,
                    window_start=window_start,
                    window_end=window_end,
                    filter_clause=filter_clause,
                    raw_select="country",
                    raw_extra_where="",
                    rollup_select="country",
                    rollup_columns=("country", "request_count"),
                    rollup_extra_where="",
                    group_by="country",
                    having_threshold="2.5",
                ),
            )
            win_raw_where = "country IN (SELECT country FROM win_geo)"
            win_rollup_where = win_raw_where
        elif city_ids:
            city_col = COLUMNS["city"]
            region_col = COLUMNS["region"]
            win_ctes = (
                _build_window_prune_cte(
                    "win_geo",
                    table=table,
                    rollup_shape="geo",
                    use_w_rollup=use_w_rollup,
                    w_spans=w_spans,
                    window_rollup_span=window_rollup_span,
                    window_settled_hours=window_settled_hours,
                    window_unsettled_spans=window_unsettled_spans,
                    uncovered_window_rows=uncovered_window_rows,
                    w_stride=w_stride,
                    window_start=window_start,
                    window_end=window_end,
                    filter_clause=filter_clause,
                    raw_select=f"country, {city_col} AS _wc, {region_col} AS _wr",
                    raw_extra_where=f"{city_col} != ''",
                    rollup_select="country, cf_city AS _wc, cf_region AS _wr",
                    rollup_columns=("country", "cf_city", "cf_region", "request_count"),
                    rollup_extra_where="cf_city != ''",
                    group_by="country, _wc, _wr",
                    having_threshold="4.5",
                ),
            )
            win_raw_where = f"(country, {city_col}, {region_col}) IN (SELECT country, _wc, _wr FROM win_geo)"
            win_rollup_where = "(country, cf_city, cf_region) IN (SELECT country, _wc, _wr FROM win_geo)"

    cte, source = _base_cte(
        "geo",
        proj,
        rollup_shape="geo",
        rollup_span=rollup_span,
        rollup_spans=rollup_spans,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        rollup_projections=rollup_proj,
        filter_clause=filter_clause,
        weighted=True,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        uncovered_window_rows=uncovered_window_rows,
        branch_wrapper=_wrap_geo_branch,
        ctes=win_ctes,
        rollup_extra_where=win_rollup_where,
        raw_extra_where=win_raw_where,
    )
    use_sets = has_country and bool(city_ids)
    g_city = "grouping(city)" if use_sets else ("toUInt8(0)" if city_ids else "toUInt8(1)")
    city_sel = "city, region" if city_ids else "'' AS city, '' AS region"
    err_sel = "sum(w_err) AS w_err, sum(b_err) AS b_err" if has_err else "toUInt64(0) AS w_err, toUInt64(0) AS b_err"
    group_by = (
        "GROUP BY GROUPING SETS ((country), (city, region, country))"
        if use_sets
        else ("GROUP BY city, region, country" if city_ids else "GROUP BY country")
    )
    having_parts: list[str] = []
    if has_country:
        having_parts.append("(g_city = 1 AND country != '' AND w_cnt >= 3 AND b_cnt = 0)")
    city_conds: list[str] = []
    if "new_city_traffic" in active:
        city_conds.append("(w_cnt >= 5 AND b_cnt = 0)")
    if "city_surges" in active:
        city_conds.append(
            "(w_cnt >= 20 AND w_cnt > b_cnt / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
        )
    if has_err:
        city_conds.append(
            "(w_cnt >= 10 AND w_err * 1.0 / nullIf(w_cnt, 0) >= 0.10 "
            "AND (b_cnt < 50 OR w_err * 1.0 / nullIf(w_cnt, 0) >= b_err * 1.0 / nullIf(b_cnt, 0) * 3 + 0.05))"
        )
    if city_conds:
        having_parts.append(f"(g_city = 0 AND city != '' AND ({' OR '.join(city_conds)}))")
    sql = (
        f"{cte} SELECT {g_city} AS g_city, country, {city_sel}, "
        f"sum(w_cnt) AS w_cnt, sum(b_cnt) AS b_cnt, {err_sel} "
        f"FROM base {group_by} HAVING {' OR '.join(having_parts)}"
    )
    return sql, source


def _extract_geo(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    countries: list[tuple[str, int, int]] = []
    new_cities: list[tuple[str, str, str, str, int, int]] = []
    surges: list[tuple[str, str, str, str, int, int, float]] = []
    err_spikes: list[tuple[str, str, str, str, float, float | None, int, int, int]] = []
    b_scale = max(baseline_hours, 1.0)

    for r in rows:
        g_city = _int(r.get("g_city"))
        country = str(r.get("country") or "")
        w_cnt, b_cnt = _int(r.get("w_cnt")), _int(r.get("b_cnt"))
        if g_city == 1:
            if "new_country_traffic" in active and country and w_cnt >= 3 and b_cnt == 0:
                countries.append((country, w_cnt, b_cnt))
            continue
        city, region = str(r.get("city") or ""), str(r.get("region") or "")
        if not city:
            continue
        label = f"{city}, {region}, {country}"
        if "new_city_traffic" in active and w_cnt >= 5 and b_cnt == 0:
            new_cities.append((label, city, region, country, w_cnt, b_cnt))
        if "city_surges" in active and w_cnt >= 20:
            expected = b_cnt / b_scale * window_hours
            if w_cnt > expected * 3:
                surges.append((label, city, region, country, w_cnt, b_cnt, w_cnt / max(expected, 1.0)))
        if "city_error_spikes" in active and w_cnt >= 10:
            w_err, b_err = _int(r.get("w_err")), _int(r.get("b_err"))
            w_rate = w_err / w_cnt
            b_rate = (b_err / b_cnt) if b_cnt > 0 else None
            if w_rate >= 0.10 and (b_cnt < 50 or (b_rate is not None and w_rate >= b_rate * 3 + 0.05)):
                err_spikes.append((label, city, region, country, w_rate, b_rate, w_err, w_cnt, b_cnt))

    if "new_country_traffic" in active:
        out["new_country_traffic"] = sorted(countries, key=lambda x: x[1], reverse=True)[:20]
    if "new_city_traffic" in active:
        out["new_city_traffic"] = sorted(new_cities, key=lambda x: x[4], reverse=True)[:20]
    if "city_surges" in active:
        out["city_surges"] = sorted(surges, key=lambda x: x[6], reverse=True)[:15]
    if "city_error_spikes" in active:
        out["city_error_spikes"] = sorted(err_spikes, key=lambda x: x[4] - (x[5] or 0.0), reverse=True)[:15]
    return out


def _build_asn(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    proj: list[tuple[str, str]] = [("asn", _column_expr("asn", table))]
    rollup_proj: list[tuple[str, str]] = [("asn", COLUMNS["asn"])]
    if "asn_hosting_shift" in active:
        proj.append(("p_type", COLUMNS["p_type"]))
        rollup_proj.append(("p_type", COLUMNS["p_type"]))
    cte, source = _base_cte(
        "asn",
        proj,
        rollup_shape="asn",
        rollup_span=rollup_span,
        rollup_spans=rollup_spans,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        rollup_projections=rollup_proj,
        filter_clause=filter_clause,
        weighted=True,
        baseline_sample_stride=_baseline_sample_stride(baseline_hours),
        window_sample_stride=max(_window_sample_stride(window_hours), max(1, row_sample_stride)),
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        uncovered_window_rows=uncovered_window_rows,
    )
    host_cols = (
        "sumIf(n, is_w AND p_type = 'hosting') AS w_hosting, "
        "sumIf(n, is_w AND p_type != '') AS w_p_total, "
        "sumIf(n, is_b AND p_type = 'hosting') AS b_hosting, "
        "sumIf(n, is_b AND p_type != '') AS b_p_total"
        if "asn_hosting_shift" in active
        else "toUInt64(0) AS w_hosting, toUInt64(0) AS w_p_total, toUInt64(0) AS b_hosting, toUInt64(0) AS b_p_total"
    )
    conds: list[str] = []
    if "asn_concentration" in active:
        conds.append(
            "(w_total_all > 0 AND w_cnt * 1.0 / w_total_all >= 0.20 "
            "AND (b_total_all = 0 OR w_cnt * 1.0 / w_total_all >= b_cnt * 1.0 / nullIf(b_total_all, 0) * 3 + 0.10))"
        )
    if "new_asn_traffic" in active:
        conds.append("(w_cnt >= 20 AND b_cnt = 0)")
    if "asn_hosting_shift" in active:
        conds.append(
            "(w_p_total >= 50 AND (w_hosting * 1.0 / w_p_total) >= 0.3 "
            "AND (b_p_total = 0 OR (w_hosting * 1.0 / w_p_total) >= (b_hosting * 1.0 / nullIf(b_p_total, 0)) * 3 + 0.10))"
        )
    sql = (
        f"{cte}, agg AS (SELECT asn, sumIf(n, is_w) AS w_cnt, sumIf(n, is_b) AS b_cnt, "
        f"sum(sumIf(n, is_w)) OVER () AS w_total_all, sum(sumIf(n, is_b)) OVER () AS b_total_all, {host_cols} "
        "FROM base GROUP BY asn) "
        "SELECT asn, w_cnt, b_cnt, w_total_all, b_total_all, w_hosting, w_p_total, b_hosting, b_p_total "
        f"FROM agg WHERE asn IS NOT NULL AND ({' OR '.join(conds)})"
    )
    return sql, source


def _extract_asn(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    conc: list[tuple[int, int, int, int, int]] = []
    new_asns: list[tuple[int, int, int]] = []
    hosting: list[tuple[int, int, int, int, int]] = []

    for r in rows:
        asn_val = r.get("asn")
        if asn_val is None:
            continue
        asn = int(asn_val)
        w_cnt, b_cnt = _int(r.get("w_cnt")), _int(r.get("b_cnt"))
        w_tot, b_tot = _int(r.get("w_total_all")), _int(r.get("b_total_all"))
        if "asn_concentration" in active and w_tot > 0:
            w_share = w_cnt / w_tot
            if w_share >= 0.20 and (b_tot == 0 or w_share >= (b_cnt / b_tot) * 3 + 0.10):
                conc.append((asn, w_cnt, b_cnt, b_tot, w_tot))
        if "new_asn_traffic" in active and w_cnt >= 20 and b_cnt == 0:
            new_asns.append((asn, w_cnt, b_cnt))
        if "asn_hosting_shift" in active:
            w_h, w_p = _int(r.get("w_hosting")), _int(r.get("w_p_total"))
            b_h, b_p = _int(r.get("b_hosting")), _int(r.get("b_p_total"))
            if w_p >= 50 and (w_h / w_p) >= 0.3 and (b_p == 0 or (w_h / w_p) >= (b_h / b_p) * 3 + 0.10):
                hosting.append((asn, w_h, w_p, b_h, b_p))

    if "asn_concentration" in active:
        out["asn_concentration"] = sorted(conc, key=lambda x: x[1], reverse=True)[:10]
    if "new_asn_traffic" in active:
        out["new_asn_traffic"] = sorted(new_asns, key=lambda x: x[1], reverse=True)[:20]
    if "asn_hosting_shift" in active:
        out["asn_hosting_shift"] = sorted(hosting, key=lambda x: x[1], reverse=True)[:15]
    return out


def _build_url_cache_window(
    active: set[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime,
    window_end: datetime,
    row_sample_stride: int = 1,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    branches, source = _single_window_branches(
        table=table,
        rollup_shape="url_cache",
        filter_clause=filter_clause,
        w_spans=w_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        uncovered_window_rows=uncovered_window_rows,
        w_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        raw_select=f"{COLUMNS['url']} AS url, {COLUMNS['cache']} AS cache",
        rollup_select="url, cf_cache AS cache",
        rollup_columns=("url", "cf_cache", "request_count"),
    )
    having_parts: list[str] = []
    if "cache_collapse" in active:
        having_parts.append("(c_w_total >= 4.5 AND c_w_hit <= c_w_total * (0.6 + 1e-9))")
    if "cacheability_regression" in active:
        having_parts.append("(p_w_total >= 9.5 AND p_w_pass >= p_w_total * (0.5 - 1e-9))")
    having_sql = " OR ".join(having_parts) if having_parts else "0 = 1"
    aggs = (
        "sumIf(n, _cs = 1) AS c_w_hit, "
        "sumIf(n, _cs IN (1, 2)) AS c_w_total, "
        "sumIf(n, _cs = 3) AS p_w_pass, "
        "sum(n) AS p_w_total"
    )
    if len(branches) == 1:
        return (
            f"/* insight:batch_url_cache_window */ SELECT url, {aggs} "
            f"FROM (SELECT url, n, {_URL_CACHE_CLASS_SQL} AS _cs FROM ({branches[0][0]})) "
            f"GROUP BY url HAVING {having_sql}",
            source,
        )
    wrapped = [
        f"SELECT url, {aggs} FROM (SELECT url, n, {_URL_CACHE_CLASS_SQL} AS _cs FROM ({b_sql})) GROUP BY url"
        for b_sql, _ in branches
    ]
    return (
        "/* insight:batch_url_cache_window */ SELECT url, "
        "sum(c_w_hit) AS c_w_hit, sum(c_w_total) AS c_w_total, "
        "sum(p_w_pass) AS p_w_pass, sum(p_w_total) AS p_w_total "
        f"FROM ({' UNION ALL '.join(wrapped)}) "
        f"GROUP BY url HAVING {having_sql}",
        source,
    )


def _build_url_cache_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    rollup_span: tuple[datetime, datetime] | None = None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[tuple[str, dict[str, Any], QuerySource] | None, bool]:
    urls = list(dict.fromkeys(str(r["url"]) for r in win_rows if r.get("url") is not None))
    if not urls:
        return None, False
    if baseline_start is None or window_start is None:
        return None, True
    if baseline_hours <= 0:
        return None, False
    if _json_array_wire_bytes(urls) > _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES:
        return None, True

    table = request_facts_read_table()
    params: dict[str, Any] = {}
    url_in = _candidate_in_clause(COLUMNS["url"], urls, "uc_b_url", params)
    b_spans = list(rollup_spans) if rollup_spans else ([rollup_span] if rollup_span is not None else [])
    branches, source = _baseline_only_branches(
        table=table,
        rollup_shape="url_cache",
        filter_clause=filter_clause,
        rollup_span=rollup_span,
        b_spans=b_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        b_stride=_baseline_sample_stride(baseline_hours),
        baseline_start=baseline_start,
        window_start=window_start,
        baseline_sample_plan=baseline_sample_plan,
        raw_select=f"{COLUMNS['url']} AS url, {COLUMNS['cache']} AS cache",
        rollup_select="url, cf_cache AS cache",
        rollup_columns=("url", "cf_cache", "request_count"),
        raw_key_prewhere=url_in,
        rollup_key_prewhere=url_in,
    )
    if not branches:
        return None, False
    having_parts: list[str] = []
    if "cache_collapse" in active:
        having_parts.append("c_b_total >= 20")
    if "cacheability_regression" in active:
        having_parts.append("p_b_total >= 50")
    having_sql = " OR ".join(having_parts) if having_parts else "0 = 1"
    aggs = (
        "sumIf(n, _cs = 1) AS c_b_hit, "
        "sumIf(n, _cs IN (1, 2)) AS c_b_total, "
        "sumIf(n, _cs = 3) AS p_b_pass, "
        "sum(n) AS p_b_total"
    )
    if len(branches) == 1:
        sql = (
            f"/* insight:batch_url_cache_baseline */ SELECT url, {aggs} "
            f"FROM (SELECT url, n, {_URL_CACHE_CLASS_SQL} AS _cs FROM ({branches[0][0]})) "
            f"GROUP BY url HAVING {having_sql}"
        )
        return (sql, params, source), False
    wrapped = [
        f"SELECT url, {aggs} FROM (SELECT url, n, {_URL_CACHE_CLASS_SQL} AS _cs FROM ({b_sql})) GROUP BY url"
        for b_sql, _ in branches
    ]
    sql = (
        "/* insight:batch_url_cache_baseline */ SELECT url, "
        "sum(c_b_hit) AS c_b_hit, sum(c_b_total) AS c_b_total, "
        "sum(p_b_pass) AS p_b_pass, sum(p_b_total) AS p_b_total "
        f"FROM ({' UNION ALL '.join(wrapped)}) "
        f"GROUP BY url HAVING {having_sql}"
    )
    return (sql, params, source), False


def _merge_url_cache_phase2(
    active: set[str],
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    base_by_url = {str(r["url"]): r for r in base_rows if r.get("url") is not None}
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        if w.get("url") is None:
            continue
        url = str(w["url"])
        b = base_by_url.get(url)
        if b is None:
            continue
        c_w_hit, c_w_total = _float(w.get("c_w_hit")), _float(w.get("c_w_total"))
        p_w_pass, p_w_total = _float(w.get("p_w_pass")), _float(w.get("p_w_total"))
        c_b_hit, c_b_total = _float(b.get("c_b_hit")), _float(b.get("c_b_total"))
        p_b_pass, p_b_total = _float(b.get("p_b_pass")), _float(b.get("p_b_total"))
        c_w_rate = (c_w_hit / c_w_total) if c_w_total > 0 else None
        c_b_rate = (c_b_hit / c_b_total) if c_b_total > 0 else None
        p_w_rate = (p_w_pass / p_w_total) if p_w_total > 0 else None
        p_b_rate = (p_b_pass / p_b_total) if p_b_total > 0 else None
        is_collapse = (
            "cache_collapse" in active
            and c_w_total >= 5
            and c_b_total >= 20
            and c_b_rate is not None
            and c_w_rate is not None
            and c_b_rate >= 0.40
            and c_w_rate <= c_b_rate - 0.20
            and c_w_rate <= c_b_rate * 0.6
        )
        is_pass = (
            "cacheability_regression" in active
            and p_w_total >= 10
            and p_b_total >= 50
            and p_b_rate is not None
            and p_w_rate is not None
            and p_b_rate <= 0.20
            and p_w_rate >= 0.50
            and p_w_rate >= p_b_rate + 0.30
        )
        if is_collapse or is_pass:
            merged.append(
                {
                    "url": url,
                    "c_w_rate": c_w_rate,
                    "c_b_rate": c_b_rate,
                    "c_w_total": c_w_total,
                    "c_b_total": c_b_total,
                    "p_w_rate": p_w_rate,
                    "p_b_rate": p_b_rate,
                    "p_w_total": p_w_total,
                    "p_b_total": p_b_total,
                }
            )
    return merged


def _build_url_cache(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    uncovered_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    b_stride = _baseline_sample_stride(baseline_hours)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    use_w_rollup = bool(w_spans and not filter_clause)
    win_ctes: tuple[str, ...] = ()
    win_url_where = ""
    if window_start is not None and window_end is not None:
        # cache_collapse requires c_w_total >= 5 (subset of p_w_total) and cacheability_regression requires p_w_total >= 10.
        win_ctes = (
            _build_window_prune_cte(
                "win_urls",
                table=table,
                rollup_shape="url_cache",
                use_w_rollup=use_w_rollup,
                w_spans=w_spans,
                window_rollup_span=window_rollup_span,
                window_settled_hours=window_settled_hours,
                window_unsettled_spans=window_unsettled_spans,
                uncovered_window_rows=uncovered_window_rows,
                w_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                filter_clause=filter_clause,
                raw_select="url",
                raw_extra_where="",
                rollup_select="url",
                rollup_columns=("url", "request_count"),
                rollup_extra_where="",
                group_by="url",
                having_threshold="4.5",
            ),
        )
        win_url_where = "url IN (SELECT url FROM win_urls)"

    def _wrap_url_cache_branch(branch_sql: str, kind: Literal["raw", "b_rollup", "w_rollup"]) -> str:
        # Normalize/classify cache once per row and collapse directly to GROUP BY url.
        if kind == "raw":
            aggs = (
                "sumIf(n, is_w AND _cs = 1) AS c_w_hit, sumIf(n, is_b AND _cs = 1) AS c_b_hit, "
                "sumIf(n, is_w AND _cs IN (1, 2)) AS c_w_total, sumIf(n, is_b AND _cs IN (1, 2)) AS c_b_total, "
                "sumIf(n, is_w AND _cs = 3) AS p_w_pass, sumIf(n, is_b AND _cs = 3) AS p_b_pass, "
                "sumIf(n, is_w) AS p_w_total, sumIf(n, is_b) AS p_b_total"
            )
            inner_cols = f"url, is_w, is_b, n, {_URL_CACHE_CLASS_SQL} AS _cs"
        elif kind == "b_rollup":
            aggs = (
                "toFloat64(0) AS c_w_hit, "
                "sumIf(n, _cs = 1) AS c_b_hit, "
                "toFloat64(0) AS c_w_total, "
                "sumIf(n, _cs IN (1, 2)) AS c_b_total, "
                "toFloat64(0) AS p_w_pass, "
                "sumIf(n, _cs = 3) AS p_b_pass, "
                "toFloat64(0) AS p_w_total, "
                "sum(n) AS p_b_total"
            )
            inner_cols = f"url, n, {_URL_CACHE_CLASS_SQL} AS _cs"
        else:
            aggs = (
                "sumIf(n, _cs = 1) AS c_w_hit, "
                "toFloat64(0) AS c_b_hit, "
                "sumIf(n, _cs IN (1, 2)) AS c_w_total, "
                "toFloat64(0) AS c_b_total, "
                "sumIf(n, _cs = 3) AS p_w_pass, "
                "toFloat64(0) AS p_b_pass, "
                "sum(n) AS p_w_total, "
                "toFloat64(0) AS p_b_total"
            )
            inner_cols = f"url, n, {_URL_CACHE_CLASS_SQL} AS _cs"
        return f"SELECT url, {aggs} FROM (SELECT {inner_cols} FROM ({branch_sql})) GROUP BY url"

    cte, source = _base_cte(
        "url_cache",
        [("url", COLUMNS["url"]), ("cache", COLUMNS["cache"])],
        rollup_shape="url_cache",
        rollup_span=rollup_span,
        rollup_spans=rollup_spans,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
        filter_clause=filter_clause,
        weighted=True,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_hours=baseline_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        uncovered_window_rows=uncovered_window_rows,
        branch_wrapper=_wrap_url_cache_branch,
        ctes=win_ctes,
        rollup_extra_where=win_url_where,
        raw_extra_where=win_url_where,
    )
    sql = (
        f"{cte} SELECT url, "
        "sum(c_w_hit) * 1.0 / nullIf(c_w_total, 0) AS c_w_rate, "
        "sum(c_b_hit) * 1.0 / nullIf(c_b_total, 0) AS c_b_rate, "
        "sum(c_w_total) AS c_w_total, sum(c_b_total) AS c_b_total, "
        "sum(p_w_pass) * 1.0 / nullIf(p_w_total, 0) AS p_w_rate, "
        "sum(p_b_pass) * 1.0 / nullIf(p_b_total, 0) AS p_b_rate, "
        "sum(p_w_total) AS p_w_total, sum(p_b_total) AS p_b_total "
        "FROM base "
        "GROUP BY url HAVING "
        "(c_w_total >= 5 AND c_b_total >= 20 AND c_b_rate >= 0.40 AND c_w_rate <= c_b_rate - 0.20 AND c_w_rate <= c_b_rate * 0.6) "
        "OR (p_w_total >= 10 AND p_b_total >= 50 AND p_b_rate <= 0.20 AND p_w_rate >= 0.50 AND p_w_rate >= p_b_rate + 0.30)"
    )
    return sql, source


def _extract_url_cache(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    collapse: list[tuple[str, float, float, int, int]] = []
    pass_reg: list[tuple[str, float, float, int, int]] = []
    for r in rows:
        url = str(r.get("url") or "")
        cw, cb = _int(r.get("c_w_total")), _int(r.get("c_b_total"))
        cwr, cbr = _opt_float(r.get("c_w_rate")), _opt_float(r.get("c_b_rate"))
        if (
            cw >= 5
            and cb >= 20
            and cbr is not None
            and cwr is not None
            and cbr >= 0.40
            and cwr <= cbr - 0.20
            and cwr <= cbr * 0.6
        ):
            collapse.append((url, cwr, cbr, cw, cb))
        pw, pb = _int(r.get("p_w_total")), _int(r.get("p_b_total"))
        pwr, pbr = _opt_float(r.get("p_w_rate")), _opt_float(r.get("p_b_rate"))
        if (
            pw >= 10
            and pb >= 50
            and pbr is not None
            and pwr is not None
            and pbr <= 0.20
            and pwr >= 0.50
            and pwr >= pbr + 0.30
        ):
            pass_reg.append((url, pwr, pbr, pw, pb))
    return {
        "cache_collapse": sorted(collapse, key=lambda x: x[2] - x[1], reverse=True)[:15],
        "cacheability_regression": sorted(pass_reg, key=lambda x: x[1] - x[2], reverse=True)[:15],
    }


_IMG_URL_COND = (
    "if(multiSearchAnyCaseInsensitive(url, ['.jpg', '.jpeg', '.png', '.gif']), "
    "NOT multiSearchAnyCaseInsensitive(url, ['auto=webp', 'format=auto', 'format=webp', 'format=avif']), 0)"
)
_IMG_COND = f"{COLUMNS['status']} = 200 AND {_IMG_URL_COND}"
_TTL_COND = "ttl > 0 AND hits IS NOT NULL AND age IS NOT NULL"


def _window_url_common(
    *,
    filter_clause: str,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, bool, bool, str, str, list[str], str, str, str]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    w_stride = max(1, row_sample_stride)
    weighted = w_stride > 1
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    w_sample_clause = build_pk_time_sample_clause(
        w_stride=w_stride,
        window_only=True,
        window_start=window_start,
        window_end=window_end,
    )
    time_prewhere = (
        f"{pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}"
    )
    weight_expr = f"(toFloat64({w_stride})) * ({_sample_weight_sql(table)})" if weighted else ""
    n_proj = f", {weight_expr} AS n" if weighted else ""
    common_where = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    common_where_sql = f" WHERE {' AND '.join(common_where)}" if common_where else ""
    cnt_zero = "toFloat64(0)" if weighted else "toUInt64(0)"
    return table, is_v2, weighted, time_prewhere, n_proj, common_where, common_where_sql, cnt_zero, weight_expr


def _window_url_tl_cand_subquery(
    *,
    table: str,
    is_v2: bool,
    weighted: bool,
    time_prewhere: str,
    weight_expr: str,
    common_where: list[str],
) -> str:
    tl_pre_pred = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    tl_el = "`_cf_elapsed`" if is_v2 else COLUMNS["elapsed"]
    tl_where_parts = [*common_where, "url != ''"] + ([] if is_v2 else [f"({COLUMNS['elapsed']}) IS NOT NULL"])
    tl_cnt_expr = f"sum({weight_expr})" if weighted else "count()"
    return (
        f"SELECT {COLUMNS['url']} AS url FROM {table} PREWHERE {time_prewhere} "
        f"AND {tl_pre_pred} WHERE {' AND '.join(tl_where_parts)} "
        f"GROUP BY url HAVING {tl_cnt_expr} >= 20 AND "
        f"(ifNull(toFloat64(min({tl_el})), 0) <= 0 OR toFloat64(max({tl_el})) > 5.0 * toFloat64(min({tl_el})))"
    )


def _window_url_img_cand_subquery(
    *,
    table: str,
    is_v2: bool,
    weighted: bool,
    time_prewhere: str,
    n_proj: str,
    common_where_sql: str,
) -> str:
    img_pre_pred = "`_cf_status` = 200" if is_v2 else f"{COLUMNS['status']} = 200"
    resp_bytes_expr = (
        "toInt64(`_cf_resp_bytes`)"
        if is_v2
        else f"if(custom_fields['resp_bytes'] != '', {COLUMNS['resp_bytes']}, NULL)"
    )
    img_bytes_expr = "sum(resp_bytes * n)" if weighted else "sum(resp_bytes)"
    return (
        f"SELECT url FROM (SELECT {COLUMNS['url']} AS url, {resp_bytes_expr} AS resp_bytes{n_proj} "
        f"FROM {table} PREWHERE {time_prewhere} AND {img_pre_pred}{common_where_sql}) "
        f"GROUP BY url HAVING if(ifNull({img_bytes_expr}, 0) > 1024 * 512, {_IMG_URL_COND}, 0)"
    )


def _build_window_url_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> str:
    """Phase 1: single narrow scan computing TTL/retries and exact bounds for TL/image URLs (no TDigest, no UA)."""
    table, is_v2, weighted, time_prewhere, n_proj, common_where, common_where_sql, cnt_zero, _ = _window_url_common(
        filter_clause=filter_clause,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
    )
    has_tl = "tail_latency" in active
    has_ttl = "cache_ttl_mismatch" in active
    has_img = "image_optimization_opportunities" in active
    has_ret = "origin_retries" in active

    pre_preds: list[str] = []
    inner_cols: list[str] = [f"{COLUMNS['url']} AS url"]
    mid_cols: list[str] = ["url"]
    outer_cols: list[str] = ["url"]
    having_parts: list[str] = []
    zero_bytes = "toFloat64(0)" if weighted else "toInt64(0)"

    if has_tl:
        pre_preds.append("isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''")
        inner_cols.append("`_cf_elapsed` AS _tl_el" if is_v2 else f"{COLUMNS['elapsed']} AS _tl_el")
        inner_cols.append("ifNull(url != '' AND isNotNull(_tl_el), 0) AS _tl_ok")
        mid_cols.extend(
            [
                "sumIf(n, _tl_ok) AS tl_cnt" if weighted else "countIf(_tl_ok) AS tl_cnt",
                "minIf(_tl_el, _tl_ok) AS tl_min",
                "maxIf(_tl_el, _tl_ok) AS tl_max",
            ]
        )
        tl_cond = (
            "(tl_cnt >= 20 AND (ifNull(toFloat64(tl_min), 0) <= 0 OR toFloat64(tl_max) > 5.0 * toFloat64(tl_min)))"
        )
        having_parts.append(tl_cond)
        outer_cols.append(f"toUInt8({tl_cond}) AS tl_cand")

    if has_ttl:
        pre_preds.append("isNotNull(`_cf_ttl`) AND `_cf_ttl` > 0" if is_v2 else "custom_fields['ttl'] NOT IN ('', '0')")
        if is_v2:
            inner_cols.extend(["`_cf_ttl` AS _ttl_v", "toFloat64(`_cf_hits`) AS _hits_v", "`_cf_age` AS _age_v"])
        else:
            inner_cols.extend(
                [
                    f"if(custom_fields['ttl'] != '', {COLUMNS['ttl']}, NULL) AS _ttl_v",
                    f"if(custom_fields['hits'] != '', {COLUMNS['hits']}, NULL) AS _hits_v",
                    f"if(custom_fields['age'] != '', {COLUMNS['age']}, NULL) AS _age_v",
                ]
            )
        inner_cols.append("ifNull(_ttl_v > 0 AND isNotNull(_hits_v) AND isNotNull(_age_v), 0) AS _ttl_ok")
        if weighted:
            ttl_den = "nullIf(sumIf(n, _ttl_ok), 0)"
            mid_cols.extend(
                [
                    f"(sumIf(_ttl_v * n, _ttl_ok) / {ttl_den}) AS ttl_avg_raw",
                    f"(sumIf(_hits_v * n, _ttl_ok) / {ttl_den}) AS ttl_hits_raw",
                    "round(ttl_avg_raw, 0) AS ttl_avg",
                    "round(ttl_hits_raw, 1) AS ttl_hits",
                    f"round(sumIf(_age_v * n, _ttl_ok) / {ttl_den}, 0) AS ttl_age",
                    "sumIf(n, _ttl_ok) AS ttl_cnt",
                ]
            )
        else:
            mid_cols.extend(
                [
                    "avgIf(_ttl_v, _ttl_ok) AS ttl_avg_raw",
                    "avgIf(_hits_v, _ttl_ok) AS ttl_hits_raw",
                    "round(ttl_avg_raw, 0) AS ttl_avg",
                    "round(ttl_hits_raw, 1) AS ttl_hits",
                    "round(avgIf(_age_v, _ttl_ok), 0) AS ttl_age",
                    "countIf(_ttl_ok) AS ttl_cnt",
                ]
            )
        ttl_hit = "(ttl_cnt >= 10 AND ifNull(ttl_hits_raw < 2, 0) AND ifNull(ttl_avg_raw > 60, 0))"
        having_parts.append(ttl_hit)
        outer_cols.extend(
            [
                f"if({ttl_hit}, ttl_avg_raw, NULL) AS ttl_avg_raw",
                f"if({ttl_hit}, ttl_hits_raw, NULL) AS ttl_hits_raw",
                f"if({ttl_hit}, ttl_avg, NULL) AS ttl_avg",
                f"if({ttl_hit}, ttl_hits, NULL) AS ttl_hits",
                f"if({ttl_hit}, ttl_age, NULL) AS ttl_age",
                f"if({ttl_hit}, ttl_cnt, {cnt_zero}) AS ttl_cnt",
            ]
        )

    if has_img:
        pre_preds.append("`_cf_status` = 200" if is_v2 else f"{COLUMNS['status']} = 200")
        inner_cols.append("`_cf_status` AS _img_st" if is_v2 else f"{COLUMNS['status']} AS _img_st")
        inner_cols.append(
            "toInt64(`_cf_resp_bytes`) AS _img_rb"
            if is_v2
            else f"if(custom_fields['resp_bytes'] != '', {COLUMNS['resp_bytes']}, NULL) AS _img_rb"
        )
        inner_cols.append("ifNull(_img_st = 200, 0) AS _img_ok")
        if weighted:
            mid_cols.extend(
                [
                    "sumIf(n, _img_ok) AS img_cnt",
                    "sumIf(_img_rb * n, _img_ok) AS img_bytes",
                    "round(sumIf(_img_rb * n, _img_ok) / nullIf(sumIf(n, _img_ok), 0) / 1024, 1) AS img_avg_kb",
                ]
            )
        else:
            mid_cols.extend(
                [
                    "countIf(_img_ok) AS img_cnt",
                    "sumIf(_img_rb, _img_ok) AS img_bytes",
                    "round(avgIf(_img_rb, _img_ok) / 1024, 1) AS img_avg_kb",
                ]
            )
        img_hit = f"if(ifNull(img_bytes, 0) > 1024 * 512, {_IMG_URL_COND}, 0)"
        having_parts.append(f"({img_hit})")
        outer_cols.extend(
            [
                f"toUInt8({img_hit}) AS img_cand",
                f"if({img_hit}, img_cnt, {cnt_zero}) AS img_cnt",
                f"if({img_hit}, img_bytes, {zero_bytes}) AS img_bytes",
                f"if({img_hit}, img_avg_kb, NULL) AS img_avg_kb",
            ]
        )

    if has_ret:
        pre_preds.append(
            "isNotNull(`_cf_oretries`) AND `_cf_oretries` != 0"
            if is_v2
            else "custom_fields['oretries'] NOT IN ('', '0')"
        )
        inner_cols.append("toInt32(`_cf_oretries`) AS _ret_v" if is_v2 else f"{COLUMNS['oretries']} AS _ret_v")
        inner_cols.append("ifNull(_ret_v > 0, 0) AS _ret_ok")
        if weighted:
            mid_cols.extend(
                [
                    "sumIf(n, _ret_ok) AS ret_cnt",
                    "round(sumIf(_ret_v * n, _ret_ok) / nullIf(sumIf(n, _ret_ok), 0), 2) AS ret_avg",
                    "maxIf(_ret_v, _ret_ok) AS ret_max",
                ]
            )
        else:
            mid_cols.extend(
                [
                    "countIf(_ret_ok) AS ret_cnt",
                    "round(avgIf(_ret_v, _ret_ok), 2) AS ret_avg",
                    "maxIf(_ret_v, _ret_ok) AS ret_max",
                ]
            )
        having_parts.append("(ret_cnt >= 5)")
        outer_cols.extend(
            [
                "if(ret_cnt >= 5, ret_cnt, " + cnt_zero + ") AS ret_cnt",
                "if(ret_cnt >= 5, ret_avg, NULL) AS ret_avg",
                "if(ret_cnt >= 5, ret_max, toInt32(0)) AS ret_max",
            ]
        )

    if not pre_preds:
        return "/* insight:batch_window_url_candidates */ SELECT '' AS url WHERE 0 = 1"

    union_pre = pre_preds[0] if len(pre_preds) == 1 else "(" + " OR ".join(f"({p})" for p in pre_preds) + ")"
    return (
        f"/* insight:batch_window_url_candidates */ SELECT {', '.join(outer_cols)} "
        f"FROM (SELECT {', '.join(mid_cols)} "
        f"FROM (SELECT {', '.join(inner_cols)}{n_proj} FROM {table} "
        f"PREWHERE {time_prewhere} AND {union_pre}{common_where_sql}) "
        f"GROUP BY url HAVING {' OR '.join(having_parts)})"
    )


def _parse_window_url_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    if not rows:
        return None
    tl_urls = (
        list(dict.fromkeys(str(r["url"]) for r in rows if _int(r.get("tl_cand")) > 0 and r.get("url")))
        if "tail_latency" in active
        else []
    )
    img_urls = (
        list(dict.fromkeys(str(r["url"]) for r in rows if _int(r.get("img_cand")) > 0 and r.get("url")))
        if "image_optimization_opportunities" in active
        else []
    )
    if not tl_urls and not img_urls:
        return {"tl_urls": [], "img_urls": []}
    tl_wire = _json_array_wire_bytes(tl_urls) if tl_urls else 0
    img_wire = _json_array_wire_bytes(img_urls) if img_urls else 0
    if tl_wire + img_wire > _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES:
        if tl_urls and img_urls:
            keep_tl = tl_wire <= img_wire and tl_wire <= _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
            keep_img = img_wire < tl_wire and img_wire <= _CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
            return {
                "tl_urls": tl_urls if keep_tl else None,
                "img_urls": img_urls if keep_img else None,
            }
        return {
            "tl_urls": None if tl_urls else [],
            "img_urls": None if img_urls else [],
        }
    return {"tl_urls": tl_urls, "img_urls": img_urls}


def _merge_window_url_phase2(
    cand_rows: list[dict[str, Any]],
    phase2_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if not phase2_rows:
        return cand_rows
    by_url = {str(r.get("url") or ""): r for r in phase2_rows}
    merged: list[dict[str, Any]] = []
    for base in cand_rows:
        extra = by_url.get(str(base.get("url") or ""))
        if extra is None:
            merged.append(base)
            continue
        row = dict(base)
        if _int(base.get("tl_cand")) > 0:
            for key in ("tl_p99", "tl_p50", "tl_ratio", "tl_total"):
                if key in extra:
                    row[key] = extra[key]
        if _int(base.get("img_cand")) > 0 and "img_mob" in extra:
            row["img_mob"] = extra["img_mob"]
        merged.append(row)
    return merged


def _build_window_url_phase2(
    active: set[str],
    *,
    candidates: dict[str, list[str] | None],
    candidate_params: dict[str, Any] | None,
    filter_clause: str,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, QuerySource]:
    table, is_v2, weighted, time_prewhere, n_proj, common_where, common_where_sql, _, weight_expr = _window_url_common(
        filter_clause=filter_clause,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
    )
    tl_cands = candidates.get("tl_urls") if "tail_latency" in active else []
    img_cands = candidates.get("img_urls") if "image_optimization_opportunities" in active else []
    want_tl = tl_cands is None or bool(tl_cands)
    want_img = img_cands is None or bool(img_cands)
    if not want_tl and not want_img:
        return "/* insight:batch_window_url */ SELECT '' AS url WHERE 0 = 1", "fact"

    ctes: list[str] = []
    tl_in_expr = "0"
    img_in_expr = "0"
    if want_tl:
        if tl_cands is None:
            ctes.append(
                f"tl_urls AS ({_window_url_tl_cand_subquery(table=table, is_v2=is_v2, weighted=weighted, time_prewhere=time_prewhere, weight_expr=weight_expr, common_where=common_where)})"
            )
            tl_in_expr = "url IN (SELECT url FROM tl_urls)"
        else:
            arr_sql = _chunked_json_array_sql(tl_cands, "wu_tl", candidate_params, ch_type="String")
            tl_in_expr = f"url IN (SELECT arrayJoin({arr_sql}))"
    if want_img:
        if img_cands is None:
            ctes.append(
                f"img_urls AS ({_window_url_img_cand_subquery(table=table, is_v2=is_v2, weighted=weighted, time_prewhere=time_prewhere, n_proj=n_proj, common_where_sql=common_where_sql)})"
            )
            img_in_expr = "url IN (SELECT url FROM img_urls)"
        else:
            arr_sql = _chunked_json_array_sql(img_cands, "wu_img", candidate_params, ch_type="String")
            img_in_expr = f"url IN (SELECT arrayJoin({arr_sql}))"

    with_prefix = f"WITH {', '.join(ctes)} " if ctes else ""
    tl_pre_pred = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    tl_elapsed_expr = "toFloat64(`_cf_elapsed`)" if is_v2 else COLUMNS["elapsed"]
    img_pre_pred = "`_cf_status` = 200" if is_v2 else f"{COLUMNS['status']} = 200"
    ua_col = "`_cf_ua`" if is_v2 else COLUMNS["ua"]
    mob_expr = f"multiSearchAnyCaseInsensitive({ua_col}, ['mobi', 'android', 'iphone'])"

    if want_tl and not want_img:
        tl_where_parts = [*common_where, "url != ''"] + ([] if is_v2 else [f"({COLUMNS['elapsed']}) IS NOT NULL"])
        tl_where_parts.append(tl_in_expr)
        tl_cnt_expr = "sum(n)" if weighted else "count()"
        return (
            f"/* insight:batch_window_url */ {with_prefix}"
            "SELECT url, quantilesTDigest(0.50, 0.99)(elapsed) AS _tl_q, "
            "round(_tl_q[2] / 1000.0, 0) AS tl_p99, "
            "round(_tl_q[1] / 1000.0, 0) AS tl_p50, "
            "round(_tl_q[2] / nullIf(_tl_q[1], 0), 1) AS tl_ratio, "
            f"{tl_cnt_expr} AS tl_total "
            f"FROM (SELECT {COLUMNS['url']} AS url, {tl_elapsed_expr} AS elapsed{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {tl_pre_pred} WHERE {' AND '.join(tl_where_parts)}) "
            "GROUP BY url HAVING tl_total >= 20 AND tl_ratio > 5",
            "fact",
        )

    if want_img and not want_tl:
        img_where_sql = f" WHERE {' AND '.join([*common_where, img_in_expr])}"
        img_mob_agg = (
            "(sumIf(n, is_mob) * 1.0 / nullIf(sum(n), 0)) AS img_mob"
            if weighted
            else "(countIf(is_mob) * 1.0 / nullIf(count(), 0)) AS img_mob"
        )
        return (
            f"/* insight:batch_window_url */ {with_prefix}"
            f"SELECT url, {img_mob_agg} "
            f"FROM (SELECT {COLUMNS['url']} AS url, {mob_expr} AS is_mob{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {img_pre_pred}{img_where_sql}) "
            "GROUP BY url",
            "fact",
        )

    # Both tl_urls and img_urls active: one narrow scan gated to their union; UA regex runs only for img_urls + 200.
    both_where_sql = f" WHERE {' AND '.join([*common_where, f'({tl_in_expr} OR {img_in_expr})'])}"
    tl_ok_inner = "ifNull(url != '' AND isNotNull(_tl_el), 0)"
    img_ok_inner = "ifNull(_img_st = 200, 0)"
    tl_cnt_expr = "sumIf(n, _in_tl AND _tl_ok)" if weighted else "countIf(_in_tl AND _tl_ok)"
    img_mob_agg = (
        "(sumIf(n, _in_img AND _img_ok AND is_mob) * 1.0 / nullIf(sumIf(n, _in_img AND _img_ok), 0)) AS img_mob"
        if weighted
        else "(countIf(_in_img AND _img_ok AND is_mob) * 1.0 / nullIf(countIf(_in_img AND _img_ok), 0)) AS img_mob"
    )
    return (
        f"/* insight:batch_window_url */ {with_prefix}"
        "SELECT url, quantilesTDigestIf(0.50, 0.99)(_tl_el, _in_tl AND _tl_ok) AS _tl_q, "
        f"{tl_cnt_expr} AS tl_total, "
        "if(tl_total >= 20, round(_tl_q[2] / 1000.0, 0), NULL) AS tl_p99, "
        "if(tl_total >= 20, round(_tl_q[1] / 1000.0, 0), NULL) AS tl_p50, "
        "if(tl_total >= 20, round(_tl_q[2] / nullIf(_tl_q[1], 0), 1), NULL) AS tl_ratio, "
        f"{img_mob_agg} "
        "FROM (SELECT url, _tl_el, _tl_ok, _img_ok, _in_tl, _in_img, "
        "if(_in_img AND _img_ok, multiSearchAnyCaseInsensitive(_ua, ['mobi', 'android', 'iphone']), 0) AS is_mob"
        f"{', n' if weighted else ''} "
        f"FROM (SELECT {COLUMNS['url']} AS url, {tl_elapsed_expr} AS _tl_el, "
        f"{'_cf_status' if is_v2 else COLUMNS['status']} AS _img_st, "
        f"{ua_col} AS _ua, "
        f"{tl_ok_inner} AS _tl_ok, {img_ok_inner} AS _img_ok, "
        f"({tl_in_expr}) AS _in_tl, ({img_in_expr}) AS _in_img{n_proj} "
        f"FROM {table} PREWHERE {time_prewhere} AND (({tl_pre_pred}) OR ({img_pre_pred})){both_where_sql})) "
        "GROUP BY url",
        "fact",
    )


def _build_window_url(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, QuerySource]:
    if candidates is not None and ("tl_urls" in candidates or "img_urls" in candidates):
        return _build_window_url_phase2(
            active,
            candidates=candidates,
            candidate_params=candidate_params,
            filter_clause=filter_clause,
            window_start=window_start,
            window_end=window_end,
            row_sample_stride=row_sample_stride,
        )
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    w_stride = max(1, row_sample_stride)
    weighted = w_stride > 1
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    w_sample_clause = build_pk_time_sample_clause(
        w_stride=w_stride,
        window_only=True,
        window_start=window_start,
        window_end=window_end,
    )
    time_prewhere = (
        f"{pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_sample_clause}"
    )
    weight_expr = f"(toFloat64({w_stride})) * ({_sample_weight_sql(table)})" if weighted else ""
    n_proj = f", {weight_expr} AS n" if weighted else ""
    common_where = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    common_where_sql = f" WHERE {' AND '.join(common_where)}" if common_where else ""
    cnt_zero = "toFloat64(0)" if weighted else "toUInt64(0)"
    float_null = "CAST(NULL AS Nullable(Float64))"
    with_prefix = ""
    arm_specs: list[tuple[int, str, dict[str, str]]] = []
    outer_sel = ["url"]

    if "tail_latency" in active:
        tl_pre_pred = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
        tl_elapsed_expr = "toFloat64(`_cf_elapsed`)" if is_v2 else COLUMNS["elapsed"]
        tl_where_parts = [*common_where, "url != ''"] + ([] if is_v2 else [f"({COLUMNS['elapsed']}) IS NOT NULL"])
        tl_qual_cnt = f"sum({weight_expr})" if weighted else "count()"
        with_prefix = (
            f"WITH tl_urls AS (SELECT url FROM {table} PREWHERE {time_prewhere} "
            f"AND {tl_pre_pred} WHERE {' AND '.join(tl_where_parts)} "
            f"GROUP BY url HAVING {tl_qual_cnt} >= 20) "
        )
        tl_arm_where = f" WHERE {' AND '.join([*tl_where_parts, 'url IN (SELECT url FROM tl_urls)'])}"
        tl_cnt_expr = "sum(n)" if weighted else "count()"
        tl_sql = (
            f"SELECT url, quantilesTDigest(0.50, 0.99)(elapsed) AS _tl_q, "
            "round(_tl_q[2] / 1000.0, 0) AS tl_p99, "
            "round(_tl_q[1] / 1000.0, 0) AS tl_p50, "
            "round(_tl_q[2] / nullIf(_tl_q[1], 0), 1) AS tl_ratio, "
            f"{tl_cnt_expr} AS tl_total "
            f"FROM (SELECT {COLUMNS['url']} AS url, {tl_elapsed_expr} AS elapsed{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {tl_pre_pred}{tl_arm_where}) "
            "GROUP BY url HAVING (tl_total >= 20 AND tl_ratio > 5)"
        )
        arm_specs.append(
            (
                1,
                tl_sql,
                {
                    "tl_p99": "tl_p99",
                    "tl_p50": "tl_p50",
                    "tl_ratio": "tl_ratio",
                    "tl_total": "tl_total",
                },
            )
        )
        outer_sel.extend(
            [
                "anyIf(tl_p99, _arm = 1) AS tl_p99",
                "anyIf(tl_p50, _arm = 1) AS tl_p50",
                "anyIf(tl_ratio, _arm = 1) AS tl_ratio",
                "sum(tl_total) AS tl_total",
            ]
        )

    if "cache_ttl_mismatch" in active:
        ttl_pre_pred = "isNotNull(`_cf_ttl`) AND `_cf_ttl` > 0" if is_v2 else "custom_fields['ttl'] NOT IN ('', '0')"
        if is_v2:
            ttl_inner_proj = "`_cf_ttl` AS ttl, toFloat64(`_cf_hits`) AS hits, `_cf_age` AS age"
            ttl_inner_where_parts = [*common_where, "isNotNull(`_cf_hits`)", "isNotNull(`_cf_age`)"]
            ttl_outer_where = ""
        else:
            ttl_inner_proj = (
                f"if(custom_fields['ttl'] != '', {COLUMNS['ttl']}, NULL) AS ttl, "
                f"if(custom_fields['hits'] != '', {COLUMNS['hits']}, NULL) AS hits, "
                f"if(custom_fields['age'] != '', {COLUMNS['age']}, NULL) AS age"
            )
            ttl_inner_where_parts = common_where
            ttl_outer_where = f" WHERE {_TTL_COND}"
        ttl_inner_where = f" WHERE {' AND '.join(ttl_inner_where_parts)}" if ttl_inner_where_parts else ""
        if weighted:
            ttl_den = "nullIf(sum(n), 0)"
            ttl_aggs = (
                f"(sum(ttl * n) / {ttl_den}) AS ttl_avg_raw, "
                f"(sum(hits * n) / {ttl_den}) AS ttl_hits_raw, "
                "round(ttl_avg_raw, 0) AS ttl_avg, "
                "round(ttl_hits_raw, 1) AS ttl_hits, "
                f"round(sum(age * n) / {ttl_den}, 0) AS ttl_age, "
                "sum(n) AS ttl_cnt"
            )
        else:
            ttl_aggs = (
                "avg(ttl) AS ttl_avg_raw, "
                "avg(hits) AS ttl_hits_raw, "
                "round(ttl_avg_raw, 0) AS ttl_avg, "
                "round(ttl_hits_raw, 1) AS ttl_hits, "
                "round(avg(age), 0) AS ttl_age, "
                "count() AS ttl_cnt"
            )
        ttl_sql = (
            f"SELECT url, {ttl_aggs} "
            f"FROM (SELECT {COLUMNS['url']} AS url, {ttl_inner_proj}{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {ttl_pre_pred}{ttl_inner_where}){ttl_outer_where} "
            "GROUP BY url HAVING (ttl_cnt >= 10 AND ttl_hits_raw < 2 AND ttl_avg_raw > 60)"
        )
        arm_specs.append(
            (
                2,
                ttl_sql,
                {
                    "ttl_avg_raw": "ttl_avg_raw",
                    "ttl_hits_raw": "ttl_hits_raw",
                    "ttl_avg": "ttl_avg",
                    "ttl_hits": "ttl_hits",
                    "ttl_age": "ttl_age",
                    "ttl_cnt": "ttl_cnt",
                },
            )
        )
        outer_sel.extend(
            [
                "anyIf(ttl_avg_raw, _arm = 2) AS ttl_avg_raw",
                "anyIf(ttl_hits_raw, _arm = 2) AS ttl_hits_raw",
                "anyIf(ttl_avg, _arm = 2) AS ttl_avg",
                "anyIf(ttl_hits, _arm = 2) AS ttl_hits",
                "anyIf(ttl_age, _arm = 2) AS ttl_age",
                "sum(ttl_cnt) AS ttl_cnt",
            ]
        )

    if "image_optimization_opportunities" in active:
        img_pre_pred = "`_cf_status` = 200" if is_v2 else f"{COLUMNS['status']} = 200"
        ua_col = "`_cf_ua`" if is_v2 else COLUMNS["ua"]
        resp_bytes_expr = (
            "toInt64(`_cf_resp_bytes`)"
            if is_v2
            else f"if(custom_fields['resp_bytes'] != '', {COLUMNS['resp_bytes']}, NULL)"
        )
        if weighted:
            img_aggs = (
                "sum(n) AS img_cnt, "
                "sum(resp_bytes * n) AS img_bytes, "
                "round(sum(resp_bytes * n) / nullIf(sum(n), 0) / 1024, 1) AS img_avg_kb, "
                "(sumIf(n, is_mob) * 1.0 / nullIf(sum(n), 0)) AS img_mob"
            )
        else:
            img_aggs = (
                "count() AS img_cnt, "
                "sum(resp_bytes) AS img_bytes, "
                "round(avg(resp_bytes) / 1024, 1) AS img_avg_kb, "
                "(countIf(is_mob) * 1.0 / nullIf(count(), 0)) AS img_mob"
            )
        img_sql = (
            f"SELECT url, {img_aggs} "
            f"FROM (SELECT {COLUMNS['url']} AS url, {resp_bytes_expr} AS resp_bytes, "
            f"multiSearchAnyCaseInsensitive({ua_col}, ['mobi', 'android', 'iphone']) AS is_mob{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {img_pre_pred}{common_where_sql}) "
            f"GROUP BY url HAVING ({_IMG_URL_COND}) AND img_bytes > 1024 * 512"
        )
        arm_specs.append(
            (
                3,
                img_sql,
                {
                    "img_cnt": "img_cnt",
                    "img_bytes": "img_bytes",
                    "img_avg_kb": "img_avg_kb",
                    "img_mob": "img_mob",
                },
            )
        )
        outer_sel.extend(
            [
                "sum(img_cnt) AS img_cnt",
                "sum(img_bytes) AS img_bytes",
                "anyIf(img_avg_kb, _arm = 3) AS img_avg_kb",
                "anyIf(img_mob, _arm = 3) AS img_mob",
            ]
        )

    if "origin_retries" in active:
        ret_pre_pred = (
            "isNotNull(`_cf_oretries`) AND `_cf_oretries` != 0"
            if is_v2
            else "custom_fields['oretries'] NOT IN ('', '0')"
        )
        ret_expr = "toInt32(`_cf_oretries`)" if is_v2 else COLUMNS["oretries"]
        if weighted:
            ret_aggs = (
                "sum(n) AS ret_cnt, "
                "round(sum(oretries * n) / nullIf(sum(n), 0), 2) AS ret_avg, "
                "max(oretries) AS ret_max"
            )
        else:
            ret_aggs = "count() AS ret_cnt, round(avg(oretries), 2) AS ret_avg, max(oretries) AS ret_max"
        ret_sql = (
            f"SELECT url, {ret_aggs} "
            f"FROM (SELECT {COLUMNS['url']} AS url, {ret_expr} AS oretries{n_proj} "
            f"FROM {table} PREWHERE {time_prewhere} AND {ret_pre_pred}{common_where_sql}) "
            "WHERE oretries > 0 GROUP BY url HAVING (ret_cnt >= 5)"
        )
        arm_specs.append(
            (
                4,
                ret_sql,
                {
                    "ret_cnt": "ret_cnt",
                    "ret_avg": "ret_avg",
                    "ret_max": "ret_max",
                },
            )
        )
        outer_sel.extend(
            [
                "sum(ret_cnt) AS ret_cnt",
                "anyIf(ret_avg, _arm = 4) AS ret_avg",
                "anyIf(ret_max, _arm = 4) AS ret_max",
            ]
        )

    if len(arm_specs) == 1:
        return f"/* insight:batch_window_url */ {with_prefix}{arm_specs[0][1]}", "fact"

    col_defaults: dict[str, str] = {
        "tl_p99": float_null,
        "tl_p50": float_null,
        "tl_ratio": float_null,
        "tl_total": cnt_zero,
        "ttl_avg_raw": float_null,
        "ttl_hits_raw": float_null,
        "ttl_avg": float_null,
        "ttl_hits": float_null,
        "ttl_age": float_null,
        "ttl_cnt": cnt_zero,
        "img_cnt": cnt_zero,
        "img_bytes": "toFloat64(0)" if weighted else "toInt64(0)",
        "img_avg_kb": float_null,
        "img_mob": float_null,
        "ret_cnt": cnt_zero,
        "ret_avg": float_null,
        "ret_max": "toInt32(0)",
    }
    active_cols = [col for _, _, col_map in arm_specs for col in col_map]
    union_arms: list[str] = []
    for arm_id, arm_sql, col_map in arm_specs:
        proj_parts = ["url", f"toUInt8({arm_id}) AS _arm"]
        for col in active_cols:
            proj_parts.append(f"{col} AS {col}" if col in col_map else f"{col_defaults[col]} AS {col}")
        union_arms.append(f"SELECT {', '.join(proj_parts)} FROM ({arm_sql})")
    return (
        f"/* insight:batch_window_url */ {with_prefix}"
        f"SELECT {', '.join(outer_sel)} FROM ({' UNION ALL '.join(union_arms)}) GROUP BY url",
        "fact",
    )


def _extract_window_url(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    tail: list[tuple[str, float, float, float, int]] = []
    ttl: list[tuple[float, str, float, float, float, int]] = []
    img: list[tuple[str, int, int, float, float]] = []
    ret: list[tuple[str, int, float, int, bool]] = []

    for r in rows:
        url = str(r.get("url") or "")
        if "tail_latency" in active:
            tl_tot = _int(r.get("tl_total"))
            tl_ratio = _opt_float(r.get("tl_ratio"))
            if tl_tot >= 20 and tl_ratio is not None and tl_ratio > 5:
                tail.append((url, _float(r.get("tl_p99")), _float(r.get("tl_p50")), tl_ratio, tl_tot))
        if "cache_ttl_mismatch" in active:
            ttl_cnt = _int(r.get("ttl_cnt"))
            ttl_avg = _opt_float(r.get("ttl_avg_raw"))
            ttl_hits = _opt_float(r.get("ttl_hits_raw"))
            if ttl_cnt >= 10 and ttl_hits is not None and ttl_hits < 2 and ttl_avg is not None and ttl_avg > 60:
                ttl.append((ttl_avg, url, _float(r["ttl_avg"]), _float(r["ttl_hits"]), _float(r["ttl_age"]), ttl_cnt))
        if "image_optimization_opportunities" in active:
            img_bytes = _int(r.get("img_bytes"))
            if img_bytes > 1024 * 512:
                img.append(
                    (url, _int(r.get("img_cnt")), img_bytes, _float(r.get("img_avg_kb")), _float(r.get("img_mob")))
                )
        if "origin_retries" in active:
            ret_cnt = _int(r.get("ret_cnt"))
            if ret_cnt >= 5:
                ret.append((url, ret_cnt, _float(r.get("ret_avg")), _int(r.get("ret_max")), r.get("url") is None))

    if "tail_latency" in active:
        out["tail_latency"] = sorted(tail, key=lambda x: x[3], reverse=True)[:15]
    if "cache_ttl_mismatch" in active:
        out["cache_ttl_mismatch"] = [row[1:] for row in sorted(ttl, key=lambda x: x[0], reverse=True)[:20]]
    if "image_optimization_opportunities" in active:
        out["image_optimization_opportunities"] = sorted(img, key=lambda x: x[2], reverse=True)[:15]
    if "origin_retries" in active:
        out["origin_retries"] = [
            row[:4] for row in sorted(ret, key=lambda x: (-x[2], x[0], x[4]))[: insight_result_limit("origin_retries")]
        ]
    return out


def _min_raw_count(threshold: int, weight: float) -> int:
    if weight <= 0:
        return threshold
    cnt = max(1, math.ceil(threshold / weight))
    while cnt > 1 and (cnt - 1) * weight >= threshold:
        cnt -= 1
    return cnt


def _build_latency_dim(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    lc_guards: list[str] = []
    if "pop_latency_regression" in active:
        lc_guards.append(f"{COLUMNS['pop']} != ''")
    if "region_latency" in active:
        lc_guards.append(f"{COLUMNS['server_region']} != ''")
    if "city_latency_regressions" in active:
        lc_guards.append(f"{COLUMNS['city']} != ''")
    lc_guard_sql = lc_guards[0] if len(lc_guards) == 1 else (f"({' OR '.join(lc_guards)})" if lc_guards else "")
    prewhere_clause = f"{lc_guard_sql} AND {elapsed_non_empty}" if lc_guard_sql else elapsed_non_empty
    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    proj: list[tuple[str, str]] = [("elapsed", _column_expr("elapsed", table))]
    dims: list[str] = []
    if "pop_latency_regression" in active:
        proj.append(("pop", COLUMNS["pop"]))
        dims.append("pop")
    if "region_latency" in active:
        proj.append(("server_region", COLUMNS["server_region"]))
        dims.append("reg")
    if "city_latency_regressions" in active:
        # Project city tuples directly instead of running a second window scan (win_cities);
        # HAVING w_total >= 10 AND b_total >= 50 enforces exact per-tuple counts.
        proj.extend(
            [
                ("city", COLUMNS["city"]),
                ("region_raw", COLUMNS["region"]),
                ("country_raw", COLUMNS["country"]),
            ]
        )
        dims.append("city")
    cte, source = _base_cte(
        "latency_dim",
        proj,
        row_filter="elapsed IS NOT NULL",
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        split_batch_fence=True,
    )
    use_array_join = len(dims) > 1
    has_city = "city" in dims
    g_pop = (
        ("if(dim = 0, toUInt8(0), toUInt8(1))" if use_array_join else "toUInt8(0)") if "pop" in dims else "toUInt8(1)"
    )
    g_reg = (
        ("if(dim = 1, toUInt8(0), toUInt8(1))" if use_array_join else "toUInt8(0)") if "reg" in dims else "toUInt8(1)"
    )
    g_city = ("if(dim = 2, toUInt8(0), toUInt8(1))" if use_array_join else "toUInt8(0)") if has_city else "toUInt8(1)"
    ottfb_sel = "CAST(NULL AS Nullable(Float64)) AS ottfb_p95"
    having: list[str] = []
    p_ref = "_pop" if use_array_join else "pop"
    r_ref = "_reg" if use_array_join else "server_region"
    c_ref = "_city" if use_array_join else "city"
    if "pop" in dims:
        having.append(
            f"(g_pop = 0 AND {p_ref} != '' AND w_total >= 20 AND b_total >= 50 AND w_p95 >= b_p95 * 1.5 AND w_p95 - b_p95 >= 100)"
        )
    if "reg" in dims:
        having.append(
            f"(g_reg = 0 AND {r_ref} != '' AND w_total >= 20 AND b_total >= 50 AND w_p95 >= b_p95 * 1.5 AND w_p95 - b_p95 >= 100)"
        )
    if has_city:
        having.append(
            f"(g_city = 0 AND {c_ref} != '' AND w_total >= 10 AND b_total >= 50 AND w_p95 >= b_p95 * 3.0 AND w_p95 - b_p95 >= 500)"
        )

    if use_array_join:
        sets: list[str] = []
        if "pop" in dims:
            sets.append("(pop)")
        if "reg" in dims:
            sets.append("(server_region)")
        if has_city:
            sets.append("(city, region_raw, country_raw)")

        g_pop_sel = "grouping(pop) AS g_pop, " if "pop" in dims else "toUInt8(1) AS g_pop, "
        g_reg_sel = "grouping(server_region) AS g_reg, " if "reg" in dims else "toUInt8(1) AS g_reg, "
        g_city_sel = "grouping(city) AS g_city, " if has_city else "toUInt8(1) AS g_city, "
        p_sel = "if(grouping(pop) = 0, pop, '') AS _pop, " if "pop" in dims else "'' AS _pop, "
        r_sel = "if(grouping(server_region) = 0, server_region, '') AS _reg, " if "reg" in dims else "'' AS _reg, "
        c_sel = (
            "if(grouping(city) = 0, city, '') AS _city, if(grouping(city) = 0, region_raw, '') AS region, if(grouping(city) = 0, country_raw, '') AS country, "
            if has_city
            else "'' AS _city, '' AS region, '' AS country, "
        )
        non_empty_branches: list[str] = []
        if "pop" in dims:
            non_empty_branches.append("grouping(pop) = 0, pop != '' AND w_total >= 20 AND b_total >= 50")
        if "reg" in dims:
            non_empty_branches.append(
                "grouping(server_region) = 0, server_region != '' AND w_total >= 20 AND b_total >= 50"
            )
        if has_city:
            non_empty_branches.append("grouping(city) = 0, city != '' AND w_total >= 10 AND b_total >= 50")
        if len(non_empty_branches) > 1:
            having_non_empty = f"HAVING multiIf({', '.join(non_empty_branches)}, 0)"
        else:
            having_non_empty = f"HAVING {non_empty_branches[0]}"

        cte = (
            f"{cte}, expanded AS (SELECT "
            f"{g_pop_sel}"
            f"{g_reg_sel}"
            f"{g_city_sel}"
            f"{p_sel}"
            f"{r_sel}"
            f"{c_sel}"
            "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95, "
            "quantileIf(0.95)(assumeNotNull(elapsed), is_b) / 1000.0 AS b_p95, "
            f"countIf(is_w){w_scale} AS w_total, "
            f"countIf(is_b){b_scale} AS b_total, "
            f"{ottfb_sel} "
            f"FROM base GROUP BY GROUPING SETS ({', '.join(sets)}) "
            f"{having_non_empty})"
        )
        pop_col = "_pop AS pop"
        reg_col = "_reg AS server_region"
        city_cols = "_city AS city, region, country" if has_city else "'' AS city, '' AS region, '' AS country"
        from_clause = "FROM expanded"
        elapsed_arg = "elapsed"
        g_pop = "g_pop"
        g_reg = "g_reg"
        g_city = "g_city"
        # Since we pre-aggregated in expanded, we just SELECT from it
        return (
            f"{cte} SELECT g_pop, g_reg, {g_city} AS g_city, {pop_col}, {reg_col}, {city_cols}, w_p95, b_p95, w_total, b_total, ottfb_p95 {from_clause} "
            + (f"WHERE {' OR '.join(having)}" if having else ""),
            source,
        )
    else:
        pop_col = "pop" if "pop" in dims else "'' AS pop"
        reg_col = "server_region" if "reg" in dims else "'' AS server_region"
        city_cols = (
            "city, region_raw AS region, country_raw AS country"
            if has_city
            else "'' AS city, '' AS region, '' AS country"
        )
        if dims == ["pop"]:
            from_clause = "FROM base WHERE pop != '' GROUP BY pop"
        elif dims == ["reg"]:
            from_clause = "FROM base WHERE server_region != '' GROUP BY server_region"
        else:
            from_clause = "FROM base WHERE city != '' GROUP BY city, region, country"
        elapsed_arg = "assumeNotNull(elapsed)"
    sql = (
        f"{cte} SELECT {g_pop} AS g_pop, {g_reg} AS g_reg, {g_city} AS g_city, "
        f"{pop_col}, {reg_col}, {city_cols}, "
        f"quantileIf(0.95)({elapsed_arg}, is_w) / 1000.0 AS w_p95, "
        f"quantileIf(0.95)({elapsed_arg}, is_b) / 1000.0 AS b_p95, "
        f"countIf(is_w){w_scale} AS w_total, countIf(is_b){b_scale} AS b_total, {ottfb_sel} "
        f"{from_clause} HAVING {' OR '.join(having)}"
    )
    return sql, source


def _build_latency_dim_window(
    active: set[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    lc_guards: list[str] = []
    if "pop_latency_regression" in active:
        lc_guards.append(f"{COLUMNS['pop']} != ''")
    if "region_latency" in active:
        lc_guards.append(f"{COLUMNS['server_region']} != ''")
    if "city_latency_regressions" in active:
        lc_guards.append(f"{COLUMNS['city']} != ''")
    lc_guard_sql = lc_guards[0] if len(lc_guards) == 1 else (f"({' OR '.join(lc_guards)})" if lc_guards else "")
    prewhere_clause = f"{lc_guard_sql} AND {elapsed_non_empty}" if lc_guard_sql else elapsed_non_empty
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    proj: list[tuple[str, str]] = [("elapsed", _column_expr("elapsed", table))]
    dims: list[str] = []
    if "pop_latency_regression" in active:
        proj.append(("pop", COLUMNS["pop"]))
        dims.append("pop")
    if "region_latency" in active:
        proj.append(("server_region", COLUMNS["server_region"]))
        dims.append("reg")
    if "city_latency_regressions" in active:
        proj.extend(
            [
                ("city", COLUMNS["city"]),
                ("region_raw", COLUMNS["region"]),
                ("country_raw", COLUMNS["country"]),
            ]
        )
        dims.append("city")
    cte, source = _base_cte(
        "latency_dim_window",
        proj,
        window_only=True,
        row_filter="elapsed IS NOT NULL",
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        window_sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
        split_batch_fence=True,
    )
    has_pop = "pop" in dims
    has_reg = "reg" in dims
    has_city = "city" in dims
    if len(dims) > 1:
        sets: list[str] = []
        if has_pop:
            sets.append("(pop)")
        if has_reg:
            sets.append("(server_region)")
        if has_city:
            sets.append("(city, region_raw, country_raw)")
        g_pop_sel = "grouping(pop) AS g_pop, " if has_pop else "toUInt8(1) AS g_pop, "
        g_reg_sel = "grouping(server_region) AS g_reg, " if has_reg else "toUInt8(1) AS g_reg, "
        g_city_sel = "grouping(city) AS g_city, " if has_city else "toUInt8(1) AS g_city, "
        p_sel = "if(grouping(pop) = 0, pop, '') AS _pop, " if has_pop else "'' AS _pop, "
        r_sel = "if(grouping(server_region) = 0, server_region, '') AS _reg, " if has_reg else "'' AS _reg, "
        c_sel = (
            "if(grouping(city) = 0, city, '') AS _city, "
            "if(grouping(city) = 0, region_raw, '') AS region, "
            "if(grouping(city) = 0, country_raw, '') AS country, "
            if has_city
            else "'' AS _city, '' AS region, '' AS country, "
        )
        having_branches: list[str] = []
        if has_pop:
            having_branches.append("grouping(pop) = 0, pop != '' AND w_total >= 20")
        if has_reg:
            having_branches.append("grouping(server_region) = 0, server_region != '' AND w_total >= 20")
        if has_city:
            having_branches.append("grouping(city) = 0, city != '' AND w_total >= 10")
        having_sql = f"multiIf({', '.join(having_branches)}, 0)"
        return (
            f"{cte} SELECT g_pop, g_reg, g_city, _pop AS pop, _reg AS server_region, _city AS city, "
            "region, country, w_p95, w_total "
            f"FROM (SELECT {g_pop_sel}{g_reg_sel}{g_city_sel}{p_sel}{r_sel}{c_sel}"
            "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS w_p95, "
            f"count(){w_scale} AS w_total "
            f"FROM base GROUP BY GROUPING SETS ({', '.join(sets)}) "
            f"HAVING {having_sql}) "
            f"LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1} BY g_pop, g_reg, g_city",
            source,
        )
    g_pop = "toUInt8(0)" if has_pop else "toUInt8(1)"
    g_reg = "toUInt8(0)" if has_reg else "toUInt8(1)"
    g_city = "toUInt8(0)" if has_city else "toUInt8(1)"
    pop_col = "pop" if has_pop else "'' AS pop"
    reg_col = "server_region" if has_reg else "'' AS server_region"
    city_cols = (
        "city, region_raw AS region, country_raw AS country" if has_city else "'' AS city, '' AS region, '' AS country"
    )
    if dims == ["pop"]:
        from_clause = "FROM base WHERE pop != '' GROUP BY pop HAVING w_total >= 20"
    elif dims == ["reg"]:
        from_clause = "FROM base WHERE server_region != '' GROUP BY server_region HAVING w_total >= 20"
    else:
        from_clause = "FROM base WHERE city != '' GROUP BY city, region, country HAVING w_total >= 10"
    return (
        f"{cte} SELECT {g_pop} AS g_pop, {g_reg} AS g_reg, {g_city} AS g_city, "
        f"{pop_col}, {reg_col}, {city_cols}, "
        "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS w_p95, "
        f"count(){w_scale} AS w_total "
        f"{from_clause} LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1}",
        source,
    )


def _build_latency_and_url_perf_candidates_fused(
    lat_active: set[str],
    url_active: set[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> str:
    """Single window scan serving both ``batch_latency_dim_window`` and ``batch_url_perf_candidates``."""
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    elapsed_expr = _column_expr("elapsed", table)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    min_url_cnt = _min_raw_count(5, float(w_stride))
    has_pop = "pop_latency_regression" in lat_active
    has_reg = "region_latency" in lat_active
    has_city = "city_latency_regressions" in lat_active
    has_url = "latency_regression" in url_active
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    win_sample = build_pk_time_sample_clause(
        w_stride=w_stride,
        window_only=True,
        window_start=window_start,
        window_end=window_end,
    )
    common_where_parts = (
        ([batch_fence] if batch_fence else [])
        + ([f"({filter_clause})"] if filter_clause else [])
        + ["elapsed IS NOT NULL"]
    )
    dim_cols = [f"{elapsed_expr} AS elapsed"]
    lc_guards: list[str] = []
    sets: list[str] = []
    dim_arms: list[str] = []
    k1_arms: list[str] = []
    having_branches: list[str] = []
    dims: list[str] = []
    if has_pop:
        dims.append("pop")
        dim_cols.append(f"{COLUMNS['pop']} AS pop")
        lc_guards.append(f"{COLUMNS['pop']} != ''")
        sets.append("(pop)")
        dim_arms.append("grouping(pop) = 0, toUInt8(0)")
        k1_arms.append("grouping(pop) = 0, toString(pop)")
        having_branches.append("grouping(pop) = 0, pop != '' AND w_total >= 20")
    if has_reg:
        dims.append("reg")
        dim_cols.append(f"{COLUMNS['server_region']} AS server_region")
        lc_guards.append(f"{COLUMNS['server_region']} != ''")
        sets.append("(server_region)")
        dim_arms.append("grouping(server_region) = 0, toUInt8(1)")
        k1_arms.append("grouping(server_region) = 0, toString(server_region)")
        having_branches.append("grouping(server_region) = 0, server_region != '' AND w_total >= 20")
    if has_city:
        dims.append("city")
        dim_cols.extend(
            [
                f"{COLUMNS['city']} AS city",
                f"{COLUMNS['region']} AS region_raw",
                f"{COLUMNS['country']} AS country_raw",
            ]
        )
        lc_guards.append(f"{COLUMNS['city']} != ''")
        sets.append("(city, region_raw, country_raw)")
        dim_arms.append("grouping(city) = 0, toUInt8(2)")
        k1_arms.append("grouping(city) = 0, toString(city)")
        having_branches.append("grouping(city) = 0, city != '' AND w_total >= 10")
    base_prewhere = (
        f"{pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample}"
    )
    branches: list[str] = []
    if dims:
        lc_guard_sql = lc_guards[0] if len(lc_guards) == 1 else f"({' OR '.join(lc_guards)})"
        lc_from = (
            f"FROM (SELECT {', '.join(dim_cols)} FROM {table} "
            f"PREWHERE {base_prewhere} AND {lc_guard_sql} AND {elapsed_non_empty} "
            f"WHERE {' AND '.join(common_where_parts)})"
        )
        if len(dims) > 1:
            k2_expr = "if(grouping(city) = 0, toString(region_raw), '')" if has_city else "''"
            k3_expr = "if(grouping(city) = 0, toString(country_raw), '')" if has_city else "''"
            branches.append(
                f"SELECT multiIf({', '.join(dim_arms)}, toUInt8(2)) AS dim, "
                f"multiIf({', '.join(k1_arms)}, '') AS k1, "
                f"{k2_expr} AS k2, {k3_expr} AS k3, '' AS k_url, "
                "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS l_p95, "
                "toFloat64(0) AS u_p95, "
                f"count(){w_scale} AS w_total "
                f"{lc_from} "
                f"GROUP BY GROUPING SETS ({', '.join(sets)}) "
                f"HAVING multiIf({', '.join(having_branches)}, 0) "
                f"LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1} BY dim"
            )
        elif dims == ["pop"]:
            branches.append(
                "SELECT toUInt8(0) AS dim, toString(pop) AS k1, '' AS k2, '' AS k3, '' AS k_url, "
                "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS l_p95, "
                "toFloat64(0) AS u_p95, "
                f"count(){w_scale} AS w_total "
                f"{lc_from} WHERE pop != '' GROUP BY pop HAVING w_total >= 20 "
                f"LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1}"
            )
        elif dims == ["reg"]:
            branches.append(
                "SELECT toUInt8(1) AS dim, toString(server_region) AS k1, '' AS k2, '' AS k3, '' AS k_url, "
                "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS l_p95, "
                "toFloat64(0) AS u_p95, "
                f"count(){w_scale} AS w_total "
                f"{lc_from} WHERE server_region != '' GROUP BY server_region HAVING w_total >= 20 "
                f"LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1}"
            )
        else:
            branches.append(
                "SELECT toUInt8(2) AS dim, toString(city) AS k1, toString(region_raw) AS k2, "
                "toString(country_raw) AS k3, '' AS k_url, "
                "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS l_p95, "
                "toFloat64(0) AS u_p95, "
                f"count(){w_scale} AS w_total "
                f"{lc_from} WHERE city != '' GROUP BY city, region_raw, country_raw HAVING w_total >= 10 "
                f"LIMIT {_LATENCY_DIM_CANDIDATE_LIMIT + 1}"
            )
    url_where_parts = [*common_where_parts, "url != ''"]
    url_scan = (
        f"SELECT {COLUMNS['url']} AS url, {elapsed_expr} AS elapsed FROM {table} "
        f"PREWHERE {base_prewhere} AND {elapsed_non_empty} "
        f"WHERE {' AND '.join(url_where_parts)}"
    )
    if is_v2:
        qual_where_parts = (
            ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else []) + ["url != ''"]
        )
        qual_url_scan = (
            f"SELECT {COLUMNS['url']} AS url FROM {table} "
            f"PREWHERE {base_prewhere} AND {elapsed_non_empty} "
            f"WHERE {' AND '.join(qual_where_parts)}"
        )
    else:
        qual_url_scan = url_scan
    if has_url:
        # Stream slow URL hashes without GROUP BY so fast 1-hit URLs never enter a hash table,
        # then scalar-filter slow URLs by count before allocating TDigest states.
        slow_where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
        if is_v2:
            slow_prewhere = f"{base_prewhere} AND {elapsed_non_empty} AND `_cf_elapsed` >= 200000"
            slow_where_parts.append("url != ''")
        else:
            slow_prewhere = f"{base_prewhere} AND {elapsed_non_empty}"
            slow_where_parts.extend([f"{elapsed_expr} >= 200000", "url != ''"])
        slow_url_subquery = (
            f"SELECT cityHash64({COLUMNS['url']}) FROM {table} "
            f"PREWHERE {slow_prewhere} "
            f"WHERE {' AND '.join(slow_where_parts)}"
        )
        qual_urls_sql = (
            f"SELECT url FROM ({qual_url_scan}) "
            f"WHERE cityHash64(url) IN ({slow_url_subquery}) "
            f"GROUP BY url HAVING count() >= {min_url_cnt}"
        )
        url_having = "w_total >= 5 AND u_p95 >= 200.0"
    else:
        qual_urls_sql = f"SELECT url FROM ({qual_url_scan}) GROUP BY url HAVING count() >= {min_url_cnt}"
        url_having = "w_total >= 5"
    branches.append(
        "SELECT toUInt8(3) AS dim, '' AS k1, '' AS k2, '' AS k3, url AS k_url, "
        "toFloat64(0) AS l_p95, "
        "quantileTDigest(0.95)(assumeNotNull(elapsed)) / 1000.0 AS u_p95, "
        f"count(){w_scale} AS w_total "
        f"FROM ({url_scan}) "
        f"WHERE url IN ({qual_urls_sql}) "
        f"GROUP BY url HAVING {url_having} "
        f"LIMIT {_URL_PERF_CANDIDATE_LIMIT + 1}"
    )
    return (
        "SELECT if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q, "
        "if(dim = 3, "
        "formatRow('JSONEachRow', k_url AS k, u_p95 AS l_w_p95, w_total AS l_w_total), "
        "formatRow('JSONEachRow', "
        "toUInt8(dim != 0) AS g_pop, toUInt8(dim != 1) AS g_reg, toUInt8(dim != 2) AS g_city, "
        "if(dim = 0, k1, '') AS pop, if(dim = 1, k1, '') AS server_region, "
        "if(dim = 2, k1, '') AS city, k2 AS region, k3 AS country, "
        "l_p95 AS w_p95, w_total AS w_total)"
        ") AS _r "
        f"FROM ({' UNION ALL '.join(branches)})"
    )


def _scalar_in_or_eq(
    col_expr: str,
    values: list[str],
    prefix: str,
    params: dict[str, Any],
) -> tuple[str, dict[str, str]]:
    refs: dict[str, str] = {}
    for idx, val in enumerate(values):
        pname = f"{prefix}_{idx}"
        params[pname] = val
        refs[val] = f"{{{pname}:String}}"
    if len(refs) == 1:
        return f"{col_expr} = {next(iter(refs.values()))}", refs
    return f"{col_expr} IN ({', '.join(refs.values())})", refs


def _build_latency_dim_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[tuple[str, dict[str, Any]] | None, set[str]]:
    if baseline_hours <= 0:
        return None, set()
    pops: list[str] = []
    regs: list[str] = []
    cities: list[tuple[str, str, str]] = []
    for r in win_rows:
        w_tot = _int(r.get("w_total"))
        w_p95 = _opt_float(r.get("w_p95"))
        if _int(r.get("g_pop")) == 0 and "pop_latency_regression" in active:
            pop = str(r.get("pop") or "")
            if pop and w_tot >= 20 and w_p95 is not None and w_p95 >= 100.0:
                pops.append(pop)
        elif _int(r.get("g_reg")) == 0 and "region_latency" in active:
            reg = str(r.get("server_region") or "")
            if reg and w_tot >= 20 and w_p95 is not None and w_p95 >= 100.0:
                regs.append(reg)
        elif _int(r.get("g_city")) == 0 and "city_latency_regressions" in active:
            city = str(r.get("city") or "")
            if city and w_tot >= 10 and w_p95 is not None and w_p95 >= 500.0:
                cities.append((city, str(r.get("region") or ""), str(r.get("country") or "")))

    pops = list(dict.fromkeys(pops))
    regs = list(dict.fromkeys(regs))
    cities = list(dict.fromkeys(cities))
    overflow: set[str] = set()
    if len(pops) > _LATENCY_DIM_CANDIDATE_LIMIT:
        overflow.add("pop_latency_regression")
        pops = []
    if len(regs) > _LATENCY_DIM_CANDIDATE_LIMIT:
        overflow.add("region_latency")
        regs = []
    if len(cities) > _LATENCY_DIM_CANDIDATE_LIMIT:
        overflow.add("city_latency_regressions")
        cities = []
    if not pops and not regs and not cities:
        return None, overflow

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    elapsed_expr = _column_expr("elapsed", table)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    params: dict[str, Any] = {}
    pre_flags: list[str] = []
    raw_cols = [f"{elapsed_expr} AS elapsed"]
    match_flags: list[tuple[int, str]] = []
    where_parts: list[str] = []
    if batch_fence:
        where_parts.append(batch_fence)
    if filter_clause:
        where_parts.append(f"({filter_clause})")

    single_pred = ""
    city_where = ""
    if pops:
        pop_in = _candidate_in_clause(COLUMNS["pop"], pops, "lat_b_pop", params)
        single_pred = f"({pop_in})"
        pre_flags.append(f"(({pop_in}) AS in_pop)")
        match_flags.append((0, "in_pop"))
    if regs:
        reg_in = _candidate_in_clause(COLUMNS["server_region"], regs, "lat_b_reg", params)
        single_pred = f"({reg_in})"
        pre_flags.append(f"(({reg_in}) AS in_reg)")
        match_flags.append((1, "in_reg"))
    if cities:
        uniq_cities = list(dict.fromkeys(c for c, _, _ in cities))
        if len(cities) <= _LATENCY_DIM_LITERAL_CAP:
            uniq_regs = list(dict.fromkeys(r for _, r, _ in cities))
            uniq_ctrys = list(dict.fromkeys(co for _, _, co in cities))
            city_pre, city_refs = _scalar_in_or_eq(COLUMNS["city"], uniq_cities, "lat_b_city", params)
            reg_pre, reg_refs = _scalar_in_or_eq(COLUMNS["region"], uniq_regs, "lat_b_creg", params)
            ctry_pre, ctry_refs = _scalar_in_or_eq(COLUMNS["country"], uniq_ctrys, "lat_b_ctry", params)
            if len(cities) == 1:
                city_where = f"({reg_pre} AND {ctry_pre})"
                city_in = f"{ctry_pre} AND {city_pre} AND {reg_pre}"
            else:
                tuples = ", ".join(f"({city_refs[c]}, {reg_refs[r]}, {ctry_refs[co]})" for c, r, co in cities)
                city_tuple = f"({COLUMNS['city']}, {COLUMNS['region']}, {COLUMNS['country']}) IN ({tuples})"
                city_where = f"({city_tuple})"
                city_in = f"{ctry_pre} AND {city_pre} AND {reg_pre} AND ({city_tuple})"
        else:
            city_pre = _candidate_in_clause(COLUMNS["city"], uniq_cities, "lat_b_city_set", params)
            city_zip = _chunked_json_zip_sql(cities, "lat_b_city", params, ch_types=("String", "String", "String"))
            # Subquery builds one constant Set before scanning instead of re-evaluating the zip expression.
            city_tuple = (
                f"({COLUMNS['city']}, {COLUMNS['region']}, {COLUMNS['country']}) IN (SELECT arrayJoin({city_zip}))"
            )
            city_where = f"({city_tuple})"
            city_in = f"{city_pre} AND ({city_tuple})"
        single_pred = f"({city_pre})"
        pre_flags.append(f"(({city_in}) AS in_city)")
        match_flags.append((2, "in_city"))

    if len(match_flags) == 1:
        dim_code = match_flags[0][0]
        if dim_code == 0:
            raw_cols.append(f"{COLUMNS['pop']} AS pop")
        elif dim_code == 1:
            raw_cols.append(f"{COLUMNS['server_region']} AS server_region")
        else:
            raw_cols.extend(
                [
                    f"{COLUMNS['city']} AS city",
                    f"{COLUMNS['region']} AS region",
                    f"{COLUMNS['country']} AS country",
                ]
            )
            where_parts.append(city_where)
        where_parts.append(elapsed_non_empty)
        if not is_v2:
            where_parts.append("elapsed IS NOT NULL")
        base_sql = (
            f"SELECT {', '.join(raw_cols)} FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
            f"AND {single_pred} "
            f"WHERE {' AND '.join(where_parts)}"
        )
        g_pop = "toUInt8(0)" if dim_code == 0 else "toUInt8(1)"
        g_reg = "toUInt8(0)" if dim_code == 1 else "toUInt8(1)"
        g_city = "toUInt8(0)" if dim_code == 2 else "toUInt8(1)"
        pop_col = "pop" if dim_code == 0 else "'' AS pop"
        reg_col = "server_region" if dim_code == 1 else "'' AS server_region"
        city_cols = "city, region, country" if dim_code == 2 else "'' AS city, '' AS region, '' AS country"
        group_cols = "pop" if dim_code == 0 else ("server_region" if dim_code == 1 else "city, region, country")
        sql = (
            f"/* insight:batch_latency_dim_baseline */ SELECT {g_pop} AS g_pop, {g_reg} AS g_reg, {g_city} AS g_city, "
            f"{pop_col}, {reg_col}, {city_cols}, "
            "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS b_p95, "
            f"count(){b_scale} AS b_total "
            f"FROM ({base_sql}) GROUP BY {group_cols} HAVING b_total >= 50"
        )
        return (sql, params), overflow

    dim_inner_col = {0: "_pop", 1: "_reg", 2: "_city"}
    if pops:
        raw_cols.append(f"{COLUMNS['pop']} AS _pop")
    if regs:
        raw_cols.append(f"{COLUMNS['server_region']} AS _reg")
    if cities:
        raw_cols.extend(
            [
                f"{COLUMNS['city']} AS _city",
                f"{COLUMNS['region']} AS _creg",
                f"{COLUMNS['country']} AS _ctry",
            ]
        )
    dim_codes = ", ".join(f"toUInt8({code})" for code, _ in match_flags)
    if len(match_flags) == 2:
        (c0, f0), (c1, f1) = match_flags
        dim_pred = f"if(_d = {c0}, {f0}, {f1})"
        k1_expr = f"if(d = {c0}, {dim_inner_col[c0]}, {dim_inner_col[c1]}) AS k1"
    else:
        (c0, f0), (c1, f1), (_, f2) = match_flags
        dim_pred = f"multiIf(_d = {c0}, {f0}, _d = {c1}, {f1}, {f2})"
        k1_expr = "multiIf(d = 0, _pop, d = 1, _reg, _city) AS k1"
    raw_cols.append(f"arrayFilter(_d -> {dim_pred}, [{dim_codes}]) AS _dims")

    where_parts.append(elapsed_non_empty)
    if not is_v2:
        where_parts.append("elapsed IS NOT NULL")
    base_sql = (
        f"SELECT {', '.join(raw_cols)} FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
        f"AND ({' OR '.join(pre_flags)}) "
        f"WHERE {' AND '.join(where_parts)}"
    )
    g_pop = "toUInt8(d != 0)" if pops else "toUInt8(1)"
    g_reg = "toUInt8(d != 1)" if regs else "toUInt8(1)"
    g_city = "toUInt8(d != 2)" if cities else "toUInt8(1)"
    pop_col = "if(d = 0, k1, '') AS pop" if pops else "'' AS pop"
    reg_col = "if(d = 1, k1, '') AS server_region" if regs else "'' AS server_region"
    city_cols = (
        "if(d = 2, k1, '') AS city, if(d = 2, k2, '') AS region, if(d = 2, k3, '') AS country"
        if cities
        else "'' AS city, '' AS region, '' AS country"
    )
    group_cols = f"d, {k1_expr}, if(d = 2, _creg, '') AS k2, if(d = 2, _ctry, '') AS k3" if cities else f"d, {k1_expr}"
    sql = (
        f"/* insight:batch_latency_dim_baseline */ SELECT {g_pop} AS g_pop, {g_reg} AS g_reg, {g_city} AS g_city, "
        f"{pop_col}, {reg_col}, {city_cols}, "
        "quantile(0.95)(assumeNotNull(elapsed)) / 1000.0 AS b_p95, "
        f"count(){b_scale} AS b_total "
        f"FROM ({base_sql}) "
        "ARRAY JOIN _dims AS d "
        f"GROUP BY {group_cols} "
        "HAVING b_total >= 50"
    )
    return (sql, params), overflow


def _merge_latency_dim_phase2(
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    def _key(r: dict[str, Any]) -> tuple[int, int, int, str, str, str, str, str]:
        return (
            _int(r.get("g_pop")),
            _int(r.get("g_reg")),
            _int(r.get("g_city")),
            str(r.get("pop") or ""),
            str(r.get("server_region") or ""),
            str(r.get("city") or ""),
            str(r.get("region") or ""),
            str(r.get("country") or ""),
        )

    base_by_key = {_key(r): r for r in base_rows}
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        k = _key(w)
        b = base_by_key.get(k)
        if b is None:
            continue
        w_p95 = _opt_float(w.get("w_p95"))
        b_p95 = _opt_float(b.get("b_p95"))
        w_tot = _int(w.get("w_total"))
        b_tot = _int(b.get("b_total"))
        if w_p95 is None or b_p95 is None or b_tot < 50:
            continue
        g_pop, g_reg, g_city, pop, reg, city, region, country = k
        if g_pop == 0 and (not pop or w_tot < 20 or w_p95 < b_p95 * 1.5 or w_p95 - b_p95 < 100):
            continue
        if g_reg == 0 and (not reg or w_tot < 20 or w_p95 < b_p95 * 1.5 or w_p95 - b_p95 < 100):
            continue
        if g_city == 0 and (not city or w_tot < 10 or w_p95 < b_p95 * 3.0 or w_p95 - b_p95 < 500):
            continue
        merged.append(
            {
                "g_pop": g_pop,
                "g_reg": g_reg,
                "g_city": g_city,
                "pop": pop,
                "server_region": reg,
                "city": city,
                "region": region,
                "country": country,
                "w_p95": w_p95,
                "b_p95": b_p95,
                "w_total": w_tot,
                "b_total": b_tot,
                "ottfb_p95": None,
            }
        )
    return merged


def _build_region_latency_ottfb(
    regions: list[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, dict[str, Any]] | None:
    """Fetch window-only origin TTFB p95 only for already-regressed ``server_region`` values."""
    clean_regions = list(dict.fromkeys(r for r in regions if r))
    if not clean_regions:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    ottfb_non_empty = "isNotNull(`_cf_ottfb`)" if is_v2 else "custom_fields['ottfb'] != ''"
    ottfb_expr = _column_expr("ottfb", table)
    reg_params: dict[str, Any] = {}
    reg_in = _candidate_in_clause(COLUMNS["server_region"], clean_regions, "cand_reg", reg_params)
    win_from = _window_from(
        filter_clause=filter_clause,
        prewhere_clause=f"{reg_in} AND {ottfb_non_empty}",
        row_filter="" if is_v2 else f"{ottfb_expr} IS NOT NULL",
        sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
    )
    sql = (
        f"/* insight:region_latency_ottfb */ SELECT {COLUMNS['server_region']} AS server_region, "
        f"round(quantile(0.95)({ottfb_expr}) / 1000.0, 0) AS ottfb_p95 "
        f"{win_from} GROUP BY server_region HAVING count(){w_scale} >= 20"
    )
    return sql, reg_params


def _extract_latency_dim(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    pops: list[tuple[str, float, float, int, int]] = []
    regions: list[tuple[str, float, float, int, int, float | None]] = []
    cities: list[tuple[str, str, str, str, float, float, int, int]] = []

    for r in rows:
        w_p95, b_p95 = _float(r.get("w_p95")), _float(r.get("b_p95"))
        w_tot, b_tot = _int(r.get("w_total")), _int(r.get("b_total"))
        if _int(r.get("g_pop")) == 0 and "pop_latency_regression" in active:
            pop = str(r.get("pop") or "")
            if pop and w_tot >= 20 and b_tot >= 50 and w_p95 >= b_p95 * 1.5 and w_p95 - b_p95 >= 100:
                pops.append((pop, w_p95, b_p95, w_tot, b_tot))
        elif _int(r.get("g_reg")) == 0 and "region_latency" in active:
            reg = str(r.get("server_region") or "")
            if reg and w_tot >= 20 and b_tot >= 50 and w_p95 >= b_p95 * 1.5 and w_p95 - b_p95 >= 100:
                regions.append((reg, w_p95, b_p95, w_tot, b_tot, _opt_float(r.get("ottfb_p95"))))
        elif _int(r.get("g_city")) == 0 and "city_latency_regressions" in active:
            city, region, country = str(r.get("city") or ""), str(r.get("region") or ""), str(r.get("country") or "")
            if city and w_tot >= 10 and b_tot >= 50 and w_p95 >= b_p95 * 3.0 and w_p95 - b_p95 >= 500:
                cities.append((f"{city}, {region}, {country}", city, region, country, w_p95, b_p95, w_tot, b_tot))

    if "pop_latency_regression" in active:
        out["pop_latency_regression"] = sorted(pops, key=lambda x: x[1] / x[2] if x[2] else 0.0, reverse=True)[:15]
    if "region_latency" in active:
        out["region_latency"] = sorted(regions, key=lambda x: x[1] / x[2] if x[2] else 0.0, reverse=True)[:15]
    if "city_latency_regressions" in active:
        out["city_latency_regressions"] = sorted(cities, key=lambda x: x[4] / x[5] if x[5] else 0.0, reverse=True)[:15]
    return out


def _build_url_perf_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    elapsed_expr = _column_expr("elapsed", table)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    url_win_from = _window_from(
        filter_clause=filter_clause,
        row_filter="url != ''",
        prewhere_clause=elapsed_non_empty,
        sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
    )
    prefilter_having = (
        f"countIf({elapsed_expr} IS NOT NULL){w_scale} >= 5 AND max({elapsed_expr}) >= 200000"
        if "latency_regression" in active
        else f"countIf({elapsed_expr} IS NOT NULL){w_scale} >= 5"
    )
    having_parts: list[str] = []
    if "latency_regression" in active:
        having_parts.append(
            f"(countIf({elapsed_non_empty}){w_scale} >= 5 AND {_P95}({elapsed_expr}, {elapsed_non_empty}) >= 200000)"
        )
    if not having_parts:
        having_parts.append(f"countIf({elapsed_non_empty}){w_scale} >= 5")
    return (
        f"/* insight:batch_url_perf_candidates */ SELECT url AS k, "
        f"{_P95}({elapsed_expr}, {elapsed_non_empty}) / 1000.0 AS l_w_p95, "
        f"countIf({elapsed_non_empty}){w_scale} AS l_w_total {url_win_from} "
        f"AND url IN (SELECT url {url_win_from} GROUP BY url HAVING {prefilter_having}) "
        f"GROUP BY url HAVING {' OR '.join(having_parts)} "
        f"LIMIT {_URL_PERF_CANDIDATE_LIMIT + 1}"
    )


def _build_url_perf_baseline(
    active: set[str],
    candidates: dict[str, list[str] | None],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    if baseline_hours <= 0 or "latency_regression" not in active:
        return None
    raw_urls = candidates.get("url")
    if not isinstance(raw_urls, list) or not raw_urls:
        return None
    urls = list(dict.fromkeys(u for u in raw_urls if u))
    if not urls:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    elapsed_expr = _column_expr("elapsed", table)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    params: dict[str, Any] = {}
    url_in = _candidate_in_clause(COLUMNS["url"], urls, "cand_url", params)
    where_parts = (
        ([batch_fence] if batch_fence else [])
        + ([f"({filter_clause})"] if filter_clause else [])
        + ["elapsed IS NOT NULL"]
    )
    sql = (
        "/* insight:batch_url_perf_baseline */ SELECT url, "
        f"{_P95}(elapsed, elapsed IS NOT NULL) / 1000.0 AS l_b_p95, "
        f"count(){b_scale} AS l_b_total "
        f"FROM (SELECT {COLUMNS['url']} AS url, {elapsed_expr} AS elapsed FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
        f"AND ({url_in}) AND {elapsed_non_empty} "
        f"WHERE {' AND '.join(where_parts)}) "
        "GROUP BY url HAVING l_b_total >= 20"
    )
    return sql, params


def _merge_url_perf_phase2(
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    base_by_url = {str(r.get("url") or ""): r for r in base_rows if r.get("url")}
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        url = str(w.get("k") or "")
        b = base_by_url.get(url)
        if not url or b is None:
            continue
        merged.append(
            {
                "url": url,
                "l_w_p95": w.get("l_w_p95"),
                "l_w_total": w.get("l_w_total"),
                "l_b_p95": b.get("l_b_p95"),
                "l_b_total": b.get("l_b_total"),
            }
        )
    return merged


def _parse_single_key_candidates(
    key_name: str,
    rows: list[dict[str, Any]],
    *,
    limit: int = _CANDIDATE_LIMIT,
) -> dict[str, list[str] | None] | None:
    keys = [str(r["k"]) for r in rows if r.get("k")]
    if not keys:
        return None
    if len(keys) > limit:
        return {key_name: None}
    return {key_name: keys}


def _build_url_perf(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    elapsed_non_empty = "isNotNull(`_cf_elapsed`)" if is_v2 else "custom_fields['elapsed'] != ''"
    proj = [
        ("url", COLUMNS["url"]),
        ("elapsed", _column_expr("elapsed", table)),
    ]
    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    url_cands = candidates.get("url") if candidates is not None else None
    cand_clause = (
        _candidate_in_clause("url", url_cands, "cand_url", candidate_params)
        if isinstance(url_cands, list) and url_cands
        else ""
    )
    prewhere_clause = elapsed_non_empty
    row_filter = f"url != '' AND {cand_clause}" if cand_clause else "url != ''"
    cte, source = _base_cte(
        "url_perf",
        proj,
        row_filter=row_filter,
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        split_batch_fence=True,
    )
    base_filter = "" if cand_clause else "WHERE url != '' "
    sql = (
        f"{cte} SELECT url, "
        f"{_P95}(elapsed, is_w AND elapsed IS NOT NULL) / 1000.0 AS l_w_p95, "
        f"{_P95}(elapsed, is_b AND elapsed IS NOT NULL) / 1000.0 AS l_b_p95, "
        f"countIf(is_w AND elapsed IS NOT NULL){w_scale} AS l_w_total, "
        f"countIf(is_b AND elapsed IS NOT NULL){b_scale} AS l_b_total "
        "FROM base "
        f"{base_filter}"
        "GROUP BY url HAVING "
        "(l_w_total >= 5 AND l_b_total >= 20 AND l_w_p95 >= l_b_p95 * 2.0 AND l_w_p95 - l_b_p95 >= 200)"
    )
    return sql, source


def _extract_url_perf(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    lat: list[tuple[str, float, float, int, int]] = []
    for r in rows:
        url = str(r.get("url") or "")
        lw, lb = _int(r.get("l_w_total")), _int(r.get("l_b_total"))
        lwp, lbp = _opt_float(r.get("l_w_p95")), _opt_float(r.get("l_b_p95"))
        if lw >= 5 and lb >= 20 and lwp is not None and lbp is not None and lwp >= lbp * 2.0 and lwp - lbp >= 200:
            lat.append((url, lwp, lbp, lw, lb))
    return {
        "latency_regression": sorted(lat, key=lambda x: x[1] / x[2] if x[2] else 0.0, reverse=True)[:15],
    }


def _build_ip_outlier_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    window_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    stride = max(1, row_sample_stride)
    ip_hash_expr = "assumeNotNull(client_ip)" if is_v2 else ip_expr
    ip_pre = f"{ip_not_empty} AND cityHash64({ip_hash_expr}) % {stride} = 0" if stride > 1 else ip_not_empty
    has_rs = "request_size_anomaly" in active
    has_ca = "connection_abuse" in active
    w_stride = _window_sample_stride(window_hours)
    w_scale = "" if window_sample_plan is not None else (f" * {w_stride}" if w_stride > 1 else "")
    w_plan_windows = list(window_sample_plan[0]) if window_sample_plan is not None else []
    non_empty_parts: list[str] = []
    inner_cols = ["assumeNotNull(client_ip) AS _ip_raw" if is_v2 else f"{ip_expr} AS k"]
    sel_parts = ["_ip_raw" if is_v2 else "k"]
    outer_sel_parts = [f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS k"] if is_v2 else []
    having_parts: list[str] = []
    if has_rs:
        req_expr = "`_cf_req_header_bytes`" if is_v2 else _column_expr("req_header_bytes", table)
        non_empty_parts.append(
            "isNotNull(`_cf_req_header_bytes`)" if is_v2 else "custom_fields['req_header_bytes'] != ''"
        )
        inner_cols.append(f"{req_expr} AS _rs_val")
        sel_parts.extend(
            [
                "maxIf(_rs_val, _rs_val > 0) AS max_bytes",
                "avgIf(_rs_val, _rs_val > 0) AS avg_bytes",
                f"countIf(_rs_val > 0){w_scale} AS rs_w_total",
            ]
        )
        outer_sel_parts.extend(["max_bytes", "avg_bytes", "rs_w_total"])
        having_parts.append("rs_w_total >= 3")
    if has_ca:
        conn_expr = "`_cf_conn_requests`" if is_v2 else _column_expr("conn_requests", table)
        non_empty_parts.append("isNotNull(`_cf_conn_requests`)" if is_v2 else "custom_fields['conn_requests'] != ''")
        inner_cols.append(f"{conn_expr} AS _ca_val")
        sel_parts.extend(
            [
                "maxIf(_ca_val, _ca_val > 0) AS max_reqs",
                "avgIf(_ca_val, _ca_val > 0) AS avg_reqs",
                f"countIf(_ca_val > 0){w_scale} AS ca_w_total",
            ]
        )
        outer_sel_parts.extend(["max_reqs", "avg_reqs", "ca_w_total"])
        having_parts.append("(ca_w_total >= 5 AND max_reqs >= 50)")
    non_empty = non_empty_parts[0] if len(non_empty_parts) == 1 else f"({' OR '.join(non_empty_parts)})"
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    win_sample = (
        f" AND {_pk_range_or_expr(w_plan_windows)}"
        if w_plan_windows
        else build_pk_time_sample_clause(
            w_stride=1 if window_sample_plan is not None else w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
    )
    if is_v2:
        where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        return (
            f"/* insight:batch_ip_outlier_candidates */ SELECT {', '.join(outer_sel_parts)} "
            f"FROM (SELECT {', '.join(sel_parts)} "
            f"FROM (SELECT {', '.join(inner_cols)} FROM {table} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample} AND {non_empty} AND ({ip_pre})"
            f"{where_sql}) "
            f"GROUP BY _ip_raw HAVING {' OR '.join(having_parts)} "
            f"LIMIT {_IP_OUTLIER_CANDIDATE_LIMIT + 1})"
        )
    where_parts = (
        ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else []) + [non_empty]
    )
    return (
        f"/* insight:batch_ip_outlier_candidates */ SELECT {', '.join(sel_parts)} "
        f"FROM (SELECT {', '.join(inner_cols)} FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample} AND ({ip_pre}) "
        f"WHERE {' AND '.join(where_parts)}) "
        f"GROUP BY k HAVING {' OR '.join(having_parts)} "
        f"LIMIT {_IP_OUTLIER_CANDIDATE_LIMIT + 1}"
    )


def _parse_ip_outlier_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    parsed = _parse_single_key_candidates("ip", rows, limit=_IP_OUTLIER_CANDIDATE_LIMIT)
    if parsed is None or parsed.get("ip") is None:
        return parsed
    if not any("rs_w_total" in r or "ca_w_total" in r for r in rows):
        return parsed
    rs_ips = (
        [
            str(r["k"])
            for r in rows
            if r.get("k") and _int(r.get("rs_w_total")) >= 3 and (_opt_float(r.get("max_bytes")) or 0.0) > 0
        ]
        if "request_size_anomaly" in active
        else []
    )
    ca_ips = (
        [
            str(r["k"])
            for r in rows
            if r.get("k") and _int(r.get("ca_w_total")) >= 5 and (_opt_float(r.get("max_reqs")) or 0.0) >= 50
        ]
        if "connection_abuse" in active
        else []
    )
    if not rs_ips and not ca_ips:
        return None
    parsed["rs_ips"] = list(dict.fromkeys(rs_ips))
    parsed["ca_ips"] = list(dict.fromkeys(ca_ips))
    return parsed


def _ip_outlier_window_maps(
    active: set[str], win_rows: list[dict[str, Any]]
) -> tuple[dict[str, float], dict[str, float]]:
    rs_by_ip: dict[str, float] = {}
    ca_by_ip: dict[str, float] = {}
    for r in win_rows:
        ip = str(r.get("k") or "")
        if not ip:
            continue
        if "request_size_anomaly" in active:
            max_b = _opt_float(r.get("max_bytes")) or 0.0
            if _int(r.get("rs_w_total")) >= 3 and max_b > 0:
                rs_by_ip[ip] = max_b
        if "connection_abuse" in active:
            max_r = _opt_float(r.get("max_reqs")) or 0.0
            if _int(r.get("ca_w_total")) >= 5 and max_r >= 50:
                ca_by_ip[ip] = max_r
    return rs_by_ip, ca_by_ip


def _build_ip_outlier_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """Phase 2: baseline-only exact integer tail counts (zero quantile/T-Digest)."""
    if baseline_hours <= 0:
        return None
    rs_by_ip, ca_by_ip = _ip_outlier_window_maps(active, win_rows)
    if not rs_by_ip and not ca_by_ip:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    if is_v2:
        norm_rs: dict[str, float] = {}
        norm_ca: dict[str, float] = {}
        for ip, val in rs_by_ip.items():
            canon = _canonicalize_ipv6_candidate(ip)
            if canon is not None:
                norm_rs[canon] = max(norm_rs.get(canon, 0.0), val)
        for ip, val in ca_by_ip.items():
            canon = _canonicalize_ipv6_candidate(ip)
            if canon is not None:
                norm_ca[canon] = max(norm_ca.get(canon, 0.0), val)
        rs_by_ip, ca_by_ip = norm_rs, norm_ca
        if not rs_by_ip and not ca_by_ip:
            return None
    ip_expr = _column_expr("ip", table)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    _, _, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    all_ips = sorted(set(rs_by_ip) | set(ca_by_ip))
    params: dict[str, Any] = {}
    ips_arr_sql = _chunked_json_array_sql(all_ips, "io_b_t_c0", params, ch_type="String")
    with_defs = [f"arrayMap(x -> toIPv6(x), {ips_arr_sql}) AS _io_ips" if is_v2 else f"{ips_arr_sql} AS _io_ips"]
    zip_args = ["_io_ips"]
    ip_pre = _ip_v6_in_subquery("_io_ips") if is_v2 else "client_ip IN _io_ips"
    join_cols = ["p.1 AS ip"]
    raw_cols = ["assumeNotNull(client_ip) AS ip"] if is_v2 else [f"{ip_expr} AS ip"]
    non_empty_parts: list[str] = []
    sel_cols = [f"{ip_expr.replace('client_ip', 'b.ip')} AS ip"] if is_v2 else ["b.ip AS ip"]
    col_idx = 2
    if rs_by_ip:
        with_defs.append(
            f"{_chunked_json_array_sql([rs_by_ip.get(ip, 0.0) for ip in all_ips], 'io_b_t_c1', params, ch_type='Float64')} AS _io_rs"
        )
        zip_args.append("_io_rs")
        join_cols.append(f"p.{col_idx} AS rs_max")
        col_idx += 1
        rs_expr = "toInt64(`_cf_req_header_bytes`)" if is_v2 else _column_expr("req_header_bytes", table)
        raw_cols.append(f"{rs_expr} AS rs_val")
        non_empty_parts.append(
            "isNotNull(`_cf_req_header_bytes`)" if is_v2 else "custom_fields['req_header_bytes'] != ''"
        )
        sel_cols.extend(
            [
                "countIf(t.rs_max > 0 AND b.rs_val > 0) AS rs_b_total",
                "countIf(t.rs_max > 0 AND b.rs_val > 0 AND toFloat64(b.rs_val) * 3.0 >= t.rs_max) AS rs_b_hi",
            ]
        )
    if ca_by_ip:
        ca_prefix = f"io_b_t_c{col_idx - 1}"
        with_defs.append(
            f"{_chunked_json_array_sql([ca_by_ip.get(ip, 0.0) for ip in all_ips], ca_prefix, params, ch_type='Float64')} AS _io_ca"
        )
        zip_args.append("_io_ca")
        join_cols.append(f"p.{col_idx} AS ca_max")
        ca_expr = "toInt64(`_cf_conn_requests`)" if is_v2 else _column_expr("conn_requests", table)
        raw_cols.append(f"{ca_expr} AS ca_val")
        non_empty_parts.append("isNotNull(`_cf_conn_requests`)" if is_v2 else "custom_fields['conn_requests'] != ''")
        sel_cols.extend(
            [
                "countIf(t.ca_max > 0 AND b.ca_val > 0) AS ca_b_total",
                "countIf(t.ca_max > 0 AND b.ca_val > 0 AND toFloat64(b.ca_val) * 3.0 >= t.ca_max) AS ca_b_hi",
            ]
        )
    non_empty = non_empty_parts[0] if len(non_empty_parts) == 1 else f"({' OR '.join(non_empty_parts)})"
    where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
    sql = (
        f"/* insight:batch_ip_outlier_baseline */ WITH {', '.join(with_defs)} SELECT {', '.join(sel_cols)} "
        f"FROM (SELECT {', '.join(raw_cols)} FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} AND ({ip_pre}) AND {non_empty}"
        f"{where_sql}) AS b "
        f"INNER JOIN (SELECT {', '.join(join_cols)} FROM (SELECT arrayJoin(arrayZip({', '.join(zip_args)})) AS p)) AS t "
        "ON b.ip = t.ip GROUP BY b.ip"
    )
    return sql, params


def _ip_outlier_finalists(
    active: set[str],
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
) -> tuple[list[str], list[str]]:
    """Filter Phase 2 exact tail counters using the exact bound for ``quantileExact(0.95)``."""
    rs_by_ip, ca_by_ip = _ip_outlier_window_maps(active, win_rows)
    rs_finalists: list[str] = []
    ca_finalists: list[str] = []
    for r in base_rows:
        ip = str(r.get("ip") or "")
        if not ip:
            continue
        if ip in rs_by_ip:
            b_tot = _int(r.get("rs_b_total"))
            b_hi = _int(r.get("rs_b_hi"))
            if b_tot > 0 and b_hi <= math.ceil(0.05 * (b_tot - 1)):
                rs_finalists.append(ip)
        if ip in ca_by_ip:
            b_tot = _int(r.get("ca_b_total"))
            b_hi = _int(r.get("ca_b_hi"))
            if b_tot > 0 and b_hi <= math.ceil(0.05 * (b_tot - 1)):
                ca_finalists.append(ip)
    return sorted(dict.fromkeys(rs_finalists)), sorted(dict.fromkeys(ca_finalists))


def _build_ip_outlier_finalists(
    rs_finalists: list[str],
    ca_finalists: list[str],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """Phase 3: baseline-only exact p95 quantile on finalist IPs via ``idx_client_ip``."""
    rs_uniq = sorted(set(rs_finalists))
    ca_uniq = sorted(set(ca_finalists))
    all_finalists = sorted(set(rs_uniq) | set(ca_uniq))
    if not all_finalists or baseline_hours <= 0:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    rs_expr = "toInt64(`_cf_req_header_bytes`)" if is_v2 else _column_expr("req_header_bytes", table)
    rs_non_empty = "isNotNull(`_cf_req_header_bytes`)" if is_v2 else "custom_fields['req_header_bytes'] != ''"
    ca_expr = "toInt64(`_cf_conn_requests`)" if is_v2 else _column_expr("conn_requests", table)
    ca_non_empty = "isNotNull(`_cf_conn_requests`)" if is_v2 else "custom_fields['conn_requests'] != ''"
    base_pre = (
        f"PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause}"
    )
    where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
    params: dict[str, Any] = {}

    if not rs_uniq or not ca_uniq or rs_uniq == ca_uniq:
        ip_pre = _ip_candidate_in_clause(all_finalists, "io_f_ip", params, is_v2=is_v2)
        if ip_pre == "0 = 1":
            return None
        raw_cols = [f"{ip_expr} AS ip"]
        non_empty_parts: list[str] = []
        sel_cols = ["ip"]
        if rs_uniq:
            raw_cols.append(f"{rs_expr} AS rs_val")
            non_empty_parts.append(rs_non_empty)
            sel_cols.extend(
                [
                    "quantileExactIf(0.95)(rs_val, rs_val > 0) AS rs_b_p95",
                    f"countIf(rs_val > 0){b_scale} AS rs_b_total",
                ]
            )
        if ca_uniq:
            raw_cols.append(f"{ca_expr} AS ca_val")
            non_empty_parts.append(ca_non_empty)
            sel_cols.extend(
                [
                    "quantileExactIf(0.95)(ca_val, ca_val > 0) AS ca_b_p95",
                    f"countIf(ca_val > 0){b_scale} AS ca_b_total",
                ]
            )
        non_empty = non_empty_parts[0] if len(non_empty_parts) == 1 else f"({' OR '.join(non_empty_parts)})"
        sql = (
            f"/* insight:batch_ip_outlier_finalists */ SELECT {', '.join(sel_cols)} "
            f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {base_pre} AND ({ip_pre}) AND {non_empty}"
            f"{where_sql}) GROUP BY ip"
        )
        return sql, params

    rs_ip_pre = _ip_candidate_in_clause(rs_uniq, "io_f_rs_ip", params, is_v2=is_v2)
    ca_ip_pre = _ip_candidate_in_clause(ca_uniq, "io_f_ca_ip", params, is_v2=is_v2)
    zero_total = "toFloat64(0)" if "." in b_scale else "toUInt64(0)"
    arms: list[str] = []
    if rs_ip_pre != "0 = 1":
        arms.append(
            "SELECT toUInt8(0) AS _arm, ip, "
            "toFloat64(quantileExactIf(0.95)(rs_val, rs_val > 0)) AS rs_b_p95, "
            f"countIf(rs_val > 0){b_scale} AS rs_b_total, "
            f"toFloat64(0) AS ca_b_p95, {zero_total} AS ca_b_total "
            f"FROM (SELECT {ip_expr} AS ip, {rs_expr} AS rs_val FROM {table} "
            f"{base_pre} AND ({rs_ip_pre}) AND {rs_non_empty}{where_sql}) GROUP BY ip"
        )
    if ca_ip_pre != "0 = 1":
        arms.append(
            "SELECT toUInt8(1) AS _arm, ip, "
            f"toFloat64(0) AS rs_b_p95, {zero_total} AS rs_b_total, "
            "toFloat64(quantileExactIf(0.95)(ca_val, ca_val > 0)) AS ca_b_p95, "
            f"countIf(ca_val > 0){b_scale} AS ca_b_total "
            f"FROM (SELECT {ip_expr} AS ip, {ca_expr} AS ca_val FROM {table} "
            f"{base_pre} AND ({ca_ip_pre}) AND {ca_non_empty}{where_sql}) GROUP BY ip"
        )
    if not arms:
        return None
    if len(arms) == 1:
        if rs_ip_pre != "0 = 1":
            sql = (
                "/* insight:batch_ip_outlier_finalists */ SELECT ip, "
                "quantileExactIf(0.95)(rs_val, rs_val > 0) AS rs_b_p95, "
                f"countIf(rs_val > 0){b_scale} AS rs_b_total "
                f"FROM (SELECT {ip_expr} AS ip, {rs_expr} AS rs_val FROM {table} "
                f"{base_pre} AND ({rs_ip_pre}) AND {rs_non_empty}{where_sql}) GROUP BY ip"
            )
        else:
            sql = (
                "/* insight:batch_ip_outlier_finalists */ SELECT ip, "
                "quantileExactIf(0.95)(ca_val, ca_val > 0) AS ca_b_p95, "
                f"countIf(ca_val > 0){b_scale} AS ca_b_total "
                f"FROM (SELECT {ip_expr} AS ip, {ca_expr} AS ca_val FROM {table} "
                f"{base_pre} AND ({ca_ip_pre}) AND {ca_non_empty}{where_sql}) GROUP BY ip"
            )
        return sql, params
    sql = (
        "/* insight:batch_ip_outlier_finalists */ "
        "SELECT ip, "
        "anyIf(rs_b_p95, _arm = 0) AS rs_b_p95, "
        "sumIf(rs_b_total, _arm = 0) AS rs_b_total, "
        "anyIf(ca_b_p95, _arm = 1) AS ca_b_p95, "
        "sumIf(ca_b_total, _arm = 1) AS ca_b_total "
        f"FROM ({' UNION ALL '.join(arms)}) GROUP BY ip"
    )
    return sql, params


def _merge_ip_outlier_phase3(
    win_rows: list[dict[str, Any]],
    fin_rows: list[dict[str, Any]],
    rs_finalists: list[str],
    ca_finalists: list[str],
) -> list[dict[str, Any]]:
    rs_set = set(rs_finalists)
    ca_set = set(ca_finalists)
    by_ip = {str(r.get("ip") or ""): r for r in fin_rows if r.get("ip")}
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        ip = str(w.get("k") or "")
        fin = by_ip.get(ip)
        if not fin:
            continue
        row: dict[str, Any] = {"ip": ip}
        if ip in rs_set:
            row.update(
                max_bytes=w.get("max_bytes"),
                avg_bytes=w.get("avg_bytes"),
                rs_w_total=w.get("rs_w_total"),
                rs_b_p95=fin.get("rs_b_p95"),
                rs_b_total=fin.get("rs_b_total"),
            )
        if ip in ca_set:
            row.update(
                max_reqs=w.get("max_reqs"),
                avg_reqs=w.get("avg_reqs"),
                ca_w_total=w.get("ca_w_total"),
                ca_b_p95=fin.get("ca_b_p95"),
                ca_b_total=fin.get("ca_b_total"),
            )
        merged.append(row)
    return merged


def _build_ip_outlier_overflow_sql(
    active: set[str],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    window_sample_plan: BaselineSamplePlan | None = None,
    tail_filter: bool = False,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    stride = max(1, row_sample_stride)
    ip_hash_pre = f"{ip_not_empty} AND cityHash64({ip_expr}) % {stride} = 0" if stride > 1 else ""
    _, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = _window_sample_stride(window_hours)
    w_scale = "" if window_sample_plan is not None else (f" * {w_stride}" if w_stride > 1 else "")
    w_plan_windows = list(window_sample_plan[0]) if window_sample_plan is not None else []
    has_rs = "request_size_anomaly" in active
    has_ca = "connection_abuse" in active
    if not has_rs and not has_ca:
        has_rs = has_ca = True
    ip_out_expr = ip_expr.replace("client_ip", "b.raw_ip") if is_v2 else "b.raw_ip"
    raw_cols = ["client_ip AS raw_ip"]
    non_empty_parts: list[str] = []
    pos_parts: list[str] = []
    win_agg_cols = ["raw_ip"]
    win_having_parts: list[str] = []
    outer_cols = [f"{ip_out_expr} AS ip"]
    b_gate_parts: list[str] = []
    having_parts: list[str] = []
    if has_rs:
        raw_cols.append(f"{_column_expr('req_header_bytes', table)} AS rs_val")
        non_empty_parts.append(
            "isNotNull(`_cf_req_header_bytes`)" if is_v2 else "custom_fields['req_header_bytes'] != ''"
        )
        pos_parts.append("rs_val > 0")
        win_agg_cols.extend(
            [
                "maxIf(rs_val, rs_val > 0) AS max_bytes",
                "avgIf(rs_val, rs_val > 0) AS avg_bytes",
                f"countIf(rs_val > 0){w_scale} AS rs_w_total",
            ]
        )
        win_having_parts.append("rs_w_total >= 3")
        rs_b_cond = "w.rs_w_total >= 3 AND b.rs_val > 0" if has_ca else "b.rs_val > 0"
        b_gate_parts.append(f"({rs_b_cond})" if has_ca else rs_b_cond)
        outer_cols.extend(
            [
                "any(w.max_bytes) AS max_bytes",
                "any(w.avg_bytes) AS avg_bytes",
                "any(w.rs_w_total) AS rs_w_total",
            ]
        )
        if tail_filter:
            outer_cols.extend(
                [
                    f"countIf({rs_b_cond}) AS rs_b_total",
                    f"countIf({rs_b_cond} AND toFloat64(b.rs_val) * 3.0 >= toFloat64(w.max_bytes)) AS rs_b_hi",
                ]
            )
            having_parts.append(
                "(rs_w_total >= 3 AND rs_b_total > 0 AND rs_b_hi <= ceil(0.05 * (toFloat64(rs_b_total) - 1.0)))"
            )
        else:
            outer_cols.extend(
                [
                    f"quantileTDigestIf(0.95)(b.rs_val, {rs_b_cond}) AS rs_b_p95",
                    f"countIf({rs_b_cond}){b_scale} AS rs_b_total",
                ]
            )
            having_parts.append("(rs_w_total >= 3 AND rs_b_total > 0 AND max_bytes > rs_b_p95 * 3)")
    if has_ca:
        raw_cols.append(f"{_column_expr('conn_requests', table)} AS ca_val")
        non_empty_parts.append("isNotNull(`_cf_conn_requests`)" if is_v2 else "custom_fields['conn_requests'] != ''")
        pos_parts.append("ca_val > 0")
        win_agg_cols.extend(
            [
                "maxIf(ca_val, ca_val > 0) AS max_reqs",
                "avgIf(ca_val, ca_val > 0) AS avg_reqs",
                f"countIf(ca_val > 0){w_scale} AS ca_w_total",
            ]
        )
        win_having_parts.append("(ca_w_total >= 5 AND max_reqs >= 50)")
        ca_b_cond = "w.ca_w_total >= 5 AND w.max_reqs >= 50 AND b.ca_val > 0" if has_rs else "b.ca_val > 0"
        b_gate_parts.append(f"({ca_b_cond})" if has_rs else ca_b_cond)
        outer_cols.extend(
            [
                "any(w.max_reqs) AS max_reqs",
                "any(w.avg_reqs) AS avg_reqs",
                "any(w.ca_w_total) AS ca_w_total",
            ]
        )
        if tail_filter:
            outer_cols.extend(
                [
                    f"countIf({ca_b_cond}) AS ca_b_total",
                    f"countIf({ca_b_cond} AND toFloat64(b.ca_val) * 3.0 >= toFloat64(w.max_reqs)) AS ca_b_hi",
                ]
            )
            having_parts.append(
                "(ca_w_total >= 5 AND ca_b_total > 0 AND max_reqs >= 50 "
                "AND ca_b_hi <= ceil(0.05 * (toFloat64(ca_b_total) - 1.0)))"
            )
        else:
            outer_cols.extend(
                [
                    f"quantileTDigestIf(0.95)(b.ca_val, {ca_b_cond}) AS ca_b_p95",
                    f"countIf({ca_b_cond}){b_scale} AS ca_b_total",
                ]
            )
            having_parts.append("(ca_w_total >= 5 AND ca_b_total > 0 AND max_reqs >= 50 AND max_reqs > ca_b_p95 * 3)")
    sp_non_empty = non_empty_parts[0] if len(non_empty_parts) == 1 else f"({' OR '.join(non_empty_parts)})"
    sp_pos = pos_parts[0] if len(pos_parts) == 1 else f"({' OR '.join(pos_parts)})"
    b_pos_gate = b_gate_parts[0] if len(b_gate_parts) == 1 else f"({' OR '.join(b_gate_parts)})"
    # Single window pass enforces the exact metric thresholds before joining baseline-only rows
    # and gates each baseline aggregate on its metric's window predicate without referencing win twice.
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    win_sample = (
        f" AND {_pk_range_or_expr(w_plan_windows)}"
        if w_plan_windows
        else build_pk_time_sample_clause(
            w_stride=1 if window_sample_plan is not None else w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
    )
    _, _, b_sample = _baseline_pk_sample_clause(
        baseline_hours,
        baseline_start,
        window_start,
        baseline_sample_plan=baseline_sample_plan,
    )
    sp_pre = f"{sp_non_empty} AND {ip_hash_pre}" if ip_hash_pre else f"{sp_non_empty} AND {ip_not_empty}"
    shared_where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    shared_where = f" WHERE {' AND '.join(shared_where_parts)}" if shared_where_parts else ""
    marker = "batch_ip_outlier_overflow_baseline" if tail_filter else "batch_ip_outlier"
    sql = (
        f"/* insight:{marker} */ WITH win AS ("
        f"SELECT {', '.join(win_agg_cols)} FROM ("
        f"SELECT {', '.join(raw_cols)} FROM {table} "
        f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample} AND ({sp_pre}){shared_where}"
        f") WHERE {sp_pos} GROUP BY raw_ip HAVING {' OR '.join(win_having_parts)}"
        f") SELECT {', '.join(outer_cols)} FROM ("
        f"SELECT {', '.join(raw_cols)} FROM {table} "
        f"PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_sample} AND ({sp_pre}){shared_where}"
        f") AS b INNER JOIN win AS w ON b.raw_ip = w.raw_ip "
        f"WHERE {b_pos_gate} GROUP BY b.raw_ip HAVING {' OR '.join(having_parts)}"
    )
    return sql, "fact"


def _build_ip_outlier_overflow_baseline(
    active: set[str],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    window_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    """Overflow Pass 1: single ``win INNER JOIN b`` pass with exact integer tail counts (zero TDigest)."""
    return _build_ip_outlier_overflow_sql(
        active,
        filter_clause=filter_clause,
        baseline_hours=baseline_hours,
        window_hours=window_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
        baseline_sample_plan=baseline_sample_plan,
        window_sample_plan=window_sample_plan,
        tail_filter=True,
    )


def _build_ip_outlier(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    window_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    proj = [
        ("_ip_raw" if is_v2 else "ip", "assumeNotNull(client_ip)" if is_v2 else ip_expr),
        ("req_header_bytes", _column_expr("req_header_bytes", table)),
        ("conn_requests", _column_expr("conn_requests", table)),
    ]
    stride = max(1, row_sample_stride)
    ip_hash_pre = f"{ip_not_empty} AND cityHash64({ip_expr}) % {stride} = 0" if stride > 1 else ""
    ip_cands = candidates.get("ip") if candidates is not None else None
    empty_ip_cands = isinstance(ip_cands, list) and not ip_cands
    prewhere_clause = (
        _ip_candidate_in_clause(ip_cands, "cand_ip", candidate_params, is_v2=is_v2)
        if isinstance(ip_cands, list) and ip_cands
        else ""
    )
    non_empty_pred = (
        "(isNotNull(`_cf_req_header_bytes`) OR isNotNull(`_cf_conn_requests`)) AND "
        "(req_header_bytes > 0 OR conn_requests > 0)"
        if is_v2
        else (
            "(custom_fields['req_header_bytes'] != '' OR custom_fields['conn_requests'] != '') AND "
            "(req_header_bytes > 0 OR conn_requests > 0)"
        )
    )
    if empty_ip_cands:
        row_filter = "0 = 1"
        prewhere_clause = ip_hash_pre
    elif prewhere_clause:
        row_filter = non_empty_pred
    else:
        row_filter = non_empty_pred
        prewhere_clause = ip_hash_pre or ip_not_empty
    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = _window_sample_stride(window_hours)
    w_scale = "" if window_sample_plan is not None else (f" * {w_stride}" if w_stride > 1 else "")
    if ip_cands is None:
        return _build_ip_outlier_overflow_sql(
            active,
            filter_clause=filter_clause,
            baseline_hours=baseline_hours,
            window_hours=window_hours,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            row_sample_stride=row_sample_stride,
            baseline_sample_plan=baseline_sample_plan,
            window_sample_plan=window_sample_plan,
            tail_filter=False,
        )
    cte, source = _base_cte(
        "ip_outlier",
        proj,
        row_filter=row_filter,
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=1 if window_sample_plan is not None else w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        window_sample_plan=window_sample_plan,
    )
    agg_cols = (
        "maxIf(req_header_bytes, is_w AND req_header_bytes > 0) AS max_bytes, "
        "avgIf(req_header_bytes, is_w AND req_header_bytes > 0) AS avg_bytes, "
        f"countIf(is_w AND req_header_bytes > 0){w_scale} AS rs_w_total, "
        "quantileTDigestIf(0.95)(req_header_bytes, is_b AND req_header_bytes > 0) AS rs_b_p95, "
        f"countIf(is_b AND req_header_bytes > 0){b_scale} AS rs_b_total, "
        "maxIf(conn_requests, is_w AND conn_requests > 0) AS max_reqs, "
        "avgIf(conn_requests, is_w AND conn_requests > 0) AS avg_reqs, "
        f"countIf(is_w AND conn_requests > 0){w_scale} AS ca_w_total, "
        "quantileTDigestIf(0.95)(conn_requests, is_b AND conn_requests > 0) AS ca_b_p95, "
        f"countIf(is_b AND conn_requests > 0){b_scale} AS ca_b_total "
    )
    having_sql = (
        "(rs_w_total >= 3 AND rs_b_total > 0 AND max_bytes > rs_b_p95 * 3) "
        "OR (ca_w_total >= 5 AND ca_b_total > 0 AND max_reqs >= 50 AND max_reqs > ca_b_p95 * 3)"
    )
    if is_v2:
        sql = (
            f"{cte} SELECT {_v2_nonnull_ip_format_sql('_ip_raw')} AS ip, "
            "max_bytes, avg_bytes, rs_w_total, rs_b_p95, rs_b_total, "
            "max_reqs, avg_reqs, ca_w_total, ca_b_p95, ca_b_total "
            f"FROM (SELECT _ip_raw, {agg_cols}FROM base GROUP BY _ip_raw HAVING {having_sql})"
        )
    else:
        sql = f"{cte} SELECT ip, {agg_cols}FROM base GROUP BY ip HAVING {having_sql}"
    return sql, source


def _extract_ip_outlier(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    req_size: list[tuple[str, float, float, int, float]] = []
    conn_ab: list[tuple[str, float, float, int, float]] = []
    for r in rows:
        ip = str(r.get("ip") or "")
        rs_w, rs_b = _int(r.get("rs_w_total")), _int(r.get("rs_b_total"))
        max_b, b_p95 = _opt_float(r.get("max_bytes")), _opt_float(r.get("rs_b_p95"))
        if rs_w >= 3 and rs_b > 0 and max_b is not None and b_p95 is not None and max_b > b_p95 * 3:
            req_size.append((ip, max_b, _float(r.get("avg_bytes")), rs_w, b_p95))
        ca_w, ca_b = _int(r.get("ca_w_total")), _int(r.get("ca_b_total"))
        max_r, ca_p95 = _opt_float(r.get("max_reqs")), _opt_float(r.get("ca_b_p95"))
        if ca_w >= 5 and ca_b > 0 and max_r is not None and ca_p95 is not None and max_r >= 50 and max_r > ca_p95 * 3:
            conn_ab.append((ip, max_r, _float(r.get("avg_reqs")), ca_w, ca_p95))
    return {
        "request_size_anomaly": sorted(req_size, key=lambda x: x[1], reverse=True)[:15],
        "connection_abuse": sorted(conn_ab, key=lambda x: x[1], reverse=True)[:15],
    }


_REFERER_CAPTURE_MASK = capture_mask("referer")
_DEEP_URL_PATH = "url LIKE '/%/%/%' AND url NOT LIKE '%.%'"
_DEEP_URL_PROVEN = (
    f"{_DEEP_URL_PATH} AND (referer = '-' OR (referer = '' AND bitAnd(capture_v1, {_REFERER_CAPTURE_MASK}) != 0))"
)
_DEEP_URL_LEGACY = f"{_DEEP_URL_PATH} AND referer = '' AND capture_v1 = 0"
_DEEP_URL_POSSIBLE = f"{_DEEP_URL_PATH} AND (referer = '-' OR (referer = '' AND (capture_v1 = 0 OR bitAnd(capture_v1, {_REFERER_CAPTURE_MASK}) != 0)))"
_DEEP_RAW_PROVEN = (
    f"{_DEEP_URL_PATH} AND ({COLUMNS['referer']} = '-' "
    f"OR ({COLUMNS['referer']} = '' AND bitAnd(capture_v1, {_REFERER_CAPTURE_MASK}) != 0))"
)
_DEEP_RAW_POSSIBLE = (
    f"{_DEEP_URL_PATH} AND ({COLUMNS['referer']} = '-' "
    f"OR ({COLUMNS['referer']} = '' AND (capture_v1 = 0 OR bitAnd(capture_v1, {_REFERER_CAPTURE_MASK}) != 0)))"
)
_AUTH_LITERAL_LIST = ", ".join(clickhouse_string_literal(p) for p in AUTH_PATHS)
_AUTH_URL_PRED = f"url != '' AND multiSearchAnyCaseInsensitive(url, [{_AUTH_LITERAL_LIST}]) != 0 AND match(url, {{auth_regex:String}})"


def _ip_abuse_lowcard_prewhere(active: set[str], *, is_v2: bool = False) -> str:
    """1-byte LowCardinality `_cf_*` predicates safe for PREWHERE before reading `url`/`client_ip`."""
    statuses: list[str] = []
    if "content_discovery" in active:
        statuses.append("404" if is_v2 else "'404'")
    if "credential_enumeration" in active:
        statuses.extend(("401", "403") if is_v2 else ("'401'", "'403'"))
    parts: list[str] = []
    if statuses:
        status_col = "`_cf_status`" if is_v2 else "custom_fields['status']"
        parts.append(
            f"{status_col} = {statuses[0]}" if len(statuses) == 1 else f"{status_col} IN ({', '.join(statuses)})"
        )
    if "session_harvesting" in active:
        parts.append("`_cf_edge_sid` != ''" if is_v2 else "custom_fields['edge_sid'] != ''")
    if "orphaned_deep_crawl" in active:
        parts.append("`_cf_referer` IN ('', '-')" if is_v2 else "custom_fields['referer'] IN ('', '-')")
    return " OR ".join(parts)


def _ip_abuse_materialized_prefilter(
    active: set[str], *, allow_non_denied_auth: bool = False, is_v2: bool = False
) -> str:
    """Cheap materialized predicates to prune rows via `_cf_*` columns and `url` substring pre-check."""
    parts: list[str] = []
    if "content_discovery" in active:
        parts.append("url != '' AND `_cf_status` = 404" if is_v2 else "url != '' AND custom_fields['status'] = '404'")
    if "credential_enumeration" in active:
        if allow_non_denied_auth:
            parts.append(_AUTH_URL_PRED)
        else:
            status_pred = "`_cf_status` IN (401, 403)" if is_v2 else "custom_fields['status'] IN ('401', '403')"
            parts.append(f"{status_pred} AND {_AUTH_URL_PRED}")
    if "session_harvesting" in active:
        parts.append("`_cf_edge_sid` != ''" if is_v2 else "custom_fields['edge_sid'] != ''")
    if "orphaned_deep_crawl" in active:
        ref_col = "`_cf_referer`" if is_v2 else "custom_fields['referer']"
        parts.append(f"{_DEEP_URL_PATH} AND {ref_col} IN ('', '-')")
    return " OR ".join(parts)


def _merge_time_windows(windows: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    ordered = sorted((int(lo), int(hi)) for lo, hi in windows if int(hi) > int(lo))
    merged: list[tuple[int, int]] = []
    for lo, hi in ordered:
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def _ip_abuse_candidate_exprs(
    active: set[str],
    *,
    w_stride: int = 1,
    exact_referer_capture: bool = False,
    is_v2: bool = False,
    row_mask: str = "",
) -> list[tuple[str, str, str]]:
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    sh_min = max(2, math.ceil(20 / w_stride)) if w_stride > 1 else 20
    st_404 = "`_cf_status` = 404" if is_v2 else "custom_fields['status'] = '404'"
    st_denied = "`_cf_status` IN (401, 403)" if is_v2 else "custom_fields['status'] IN ('401', '403')"
    rm = f"{row_mask} AND " if row_mask else ""
    out: list[tuple[str, str, str]] = []
    if "content_discovery" in active:
        cond = f"countIf({rm}url != '' AND {st_404}){w_scale} >= 20"
        if w_stride == 1:
            cond = f"({cond} AND uniqCombinedIf(url, {rm}url != '' AND {st_404}) >= 15)"
        out.append(("content_discovery", "c_cd", cond))
    if "credential_enumeration" in active:
        out.append(
            (
                "credential_enumeration",
                "c_ce",
                f"countIf({rm}{st_denied} AND {_AUTH_URL_PRED}){w_scale} >= 20",
            )
        )
    if "session_harvesting" in active:
        edge_sid_col = "`_cf_edge_sid`" if is_v2 else COLUMNS["edge_sid"]
        out.append(
            (
                "session_harvesting",
                "c_sh",
                f"uniqCombinedIf({edge_sid_col}, {rm}{edge_sid_col} != '') >= {sh_min}",
            )
        )
    if "orphaned_deep_crawl" in active:
        ref_col = "`_cf_referer`" if is_v2 else COLUMNS["referer"]
        deep_pred = (
            _DEEP_RAW_POSSIBLE.replace(COLUMNS["referer"], ref_col)
            if exact_referer_capture
            else f"{_DEEP_URL_PATH} AND {ref_col} IN ('', '-')"
        )
        cond = f"countIf({rm}{deep_pred}){w_scale} >= 50"
        if w_stride == 1 and not exact_referer_capture:
            cond = f"({cond} AND uniqCombinedIf(url, {rm}{deep_pred}) >= 10)"
        out.append(("orphaned_deep_crawl", "c_od", cond))
    return out


def _ip_abuse_pre_having(
    active: set[str], *, w_stride: int = 1, exact_referer_capture: bool = True, is_v2: bool = False
) -> list[str]:
    return [
        expr
        for _, _, expr in _ip_abuse_candidate_exprs(
            active, w_stride=w_stride, exact_referer_capture=exact_referer_capture, is_v2=is_v2
        )
    ]


def _build_ip_abuse_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    est_window_rows: float | None = None,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    w_stride = _window_sample_stride(window_hours)
    stride = max(1, row_sample_stride)
    lowcard_pre = _ip_abuse_lowcard_prewhere(active, is_v2=is_v2)
    if stride > 1:
        ip_hash_expr = "assumeNotNull(client_ip)" if is_v2 else ip_expr
        ip_hash_pre = f"{ip_not_empty} AND cityHash64({ip_hash_expr}) % {stride} = 0"
        # Filter 1-byte LowCardinality columns before hashing client_ip across every row.
        lowcard_pre = f"({lowcard_pre}) AND {ip_hash_pre}" if lowcard_pre else ip_hash_pre
    if w_stride == 1 and window_start is not None and window_end is not None:
        sub_s = trailing_subwindow_seconds(
            to_utc_epoch_s(window_end) - to_utc_epoch_s(window_start),
            est_window_rows,
            min_seconds=600,
        )
        if sub_s is not None:
            ts_pre = f"event_timestamp >= toDateTime({to_utc_epoch_s(window_end) - sub_s}, 'UTC')"
            lowcard_pre = f"{ts_pre} AND {lowcard_pre}" if lowcard_pre else ts_pre
    prefilter = _ip_abuse_materialized_prefilter(active, is_v2=is_v2)
    row_filter = f"{ip_not_empty} AND ({prefilter})" if prefilter else ip_not_empty
    ip_abuse_win_from = _window_from(
        filter_clause=filter_clause,
        row_filter=row_filter,
        prewhere_clause=lowcard_pre,
        sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
    )
    cand_exprs = _ip_abuse_candidate_exprs(active, w_stride=w_stride, exact_referer_capture=False, is_v2=is_v2)
    flag_proj = ", ".join(f"({expr}) AS {alias}" for _, alias, expr in cand_exprs)
    aliases = [alias for _, alias, _ in cand_exprs]
    having_aliases = " OR ".join(aliases)
    if is_v2:
        inner_sel = (
            f"assumeNotNull(client_ip) AS _ip_raw, {flag_proj}" if flag_proj else "assumeNotNull(client_ip) AS _ip_raw"
        )
        outer_sel = (
            f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS k, {', '.join(aliases)}"
            if aliases
            else f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS k"
        )
        return (
            f"/* insight:batch_ip_abuse_candidates */ SELECT {outer_sel} "
            f"FROM (SELECT {inner_sel} {ip_abuse_win_from} "
            f"GROUP BY _ip_raw HAVING {having_aliases} LIMIT {_IP_ABUSE_CANDIDATE_LIMIT + 1})"
        )
    sel_cols = f"{ip_expr} AS k, {flag_proj}" if flag_proj else f"{ip_expr} AS k"
    return (
        f"/* insight:batch_ip_abuse_candidates */ SELECT {sel_cols} {ip_abuse_win_from} "
        f"GROUP BY {ip_expr} HAVING {having_aliases} LIMIT {_IP_ABUSE_CANDIDATE_LIMIT + 1}"
    )


def _build_ip_outlier_and_abuse_candidates_fused(
    io_active: set[str],
    ia_active: set[str],
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    window_sample_plan: BaselineSamplePlan | None = None,
    table: str | None = None,
) -> str:
    """Single v2 window scan serving ``batch_ip_outlier_candidates`` and ``batch_ip_abuse_candidates``."""
    resolved_table = table if table is not None else request_facts_read_table()
    if resolved_table != REQUEST_FACTS_V2_TABLE:
        raise ValueError("fused ip_outlier/ip_abuse candidate scan requires request_facts_v2")
    table = resolved_table
    w_stride = _window_sample_stride(window_hours)
    ia_w_scale = f" * {w_stride}" if w_stride > 1 else ""
    stride = max(1, row_sample_stride)
    has_rs = "request_size_anomaly" in io_active
    has_ca = "connection_abuse" in io_active

    io_plan_windows = _merge_time_windows(window_sample_plan[0]) if window_sample_plan is not None else []
    use_branch_masks = False
    io_mask_expr = ""
    ia_mask_expr = ""
    win_sample = ""
    if io_plan_windows:
        io_w_scale = ""
        io_mask_expr = _pk_range_or_expr(io_plan_windows)
        if w_stride > 1 and window_start is not None and window_end is not None:
            ia_windows = _merge_time_windows(
                _pk_range_windows(to_utc_epoch_s(window_start), to_utc_epoch_s(window_end), w_stride)
            )
            if ia_windows == io_plan_windows:
                win_sample = f" AND {io_mask_expr}"
            else:
                union_windows = _merge_time_windows([*io_plan_windows, *ia_windows])
                win_sample = f" AND {_pk_range_or_expr(union_windows)}"
                ia_mask_expr = _pk_range_or_expr(ia_windows)
                use_branch_masks = True
        elif w_stride > 1:
            ia_mask_expr = f"intDiv(toUnixTimestamp(event_timestamp), 300) % {w_stride} = 0"
            win_sample = f" AND ({io_mask_expr} OR {ia_mask_expr})"
            use_branch_masks = True
        else:
            win_sample = ""
            ia_mask_expr = ""
            use_branch_masks = True
    else:
        io_w_scale = ia_w_scale
        win_sample = build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )

    io_rm = "_in_io AND " if use_branch_masks else ""
    ia_row_mask = "_in_ia" if (use_branch_masks and ia_mask_expr) else ""
    io_non_empty_parts: list[str] = []
    inner_cols: list[str] = ["assumeNotNull(client_ip) AS _ip_raw"]
    needed_cols: list[str] = []
    if use_branch_masks:
        inner_cols.append(f"({io_mask_expr}) AS _in_io")
        if ia_mask_expr:
            inner_cols.append(f"({ia_mask_expr}) AS _in_ia")
    agg_cols = ["_ip_raw" if use_branch_masks else "assumeNotNull(client_ip) AS _ip_raw"]
    io_having_parts: list[str] = []
    io_row_fields: list[str] = [f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS k"]
    if has_rs:
        io_non_empty_parts.append("isNotNull(`_cf_req_header_bytes`)")
        needed_cols.append("`_cf_req_header_bytes`")
        agg_cols.extend(
            [
                f"maxIf(`_cf_req_header_bytes`, {io_rm}`_cf_req_header_bytes` > 0) AS max_bytes",
                f"avgIf(`_cf_req_header_bytes`, {io_rm}`_cf_req_header_bytes` > 0) AS avg_bytes",
                f"countIf({io_rm}`_cf_req_header_bytes` > 0){io_w_scale} AS rs_w_total",
            ]
        )
        io_having_parts.append("rs_w_total >= 3")
        io_row_fields.extend(["max_bytes AS max_bytes", "avg_bytes AS avg_bytes", "rs_w_total AS rs_w_total"])
    if has_ca:
        io_non_empty_parts.append("isNotNull(`_cf_conn_requests`)")
        needed_cols.append("`_cf_conn_requests`")
        agg_cols.extend(
            [
                f"maxIf(`_cf_conn_requests`, {io_rm}`_cf_conn_requests` > 0) AS max_reqs",
                f"avgIf(`_cf_conn_requests`, {io_rm}`_cf_conn_requests` > 0) AS avg_reqs",
                f"countIf({io_rm}`_cf_conn_requests` > 0){io_w_scale} AS ca_w_total",
            ]
        )
        io_having_parts.append("(ca_w_total >= 5 AND max_reqs >= 50)")
        io_row_fields.extend(["max_reqs AS max_reqs", "avg_reqs AS avg_reqs", "ca_w_total AS ca_w_total"])
    ia_lowcard_pre = _ip_abuse_lowcard_prewhere(ia_active, is_v2=True)
    if ia_active & {"content_discovery", "credential_enumeration", "orphaned_deep_crawl"}:
        needed_cols.append("url")
    if ia_active & {"content_discovery", "credential_enumeration"}:
        needed_cols.append("`_cf_status`")
    if "session_harvesting" in ia_active:
        needed_cols.append("`_cf_edge_sid`")
    if "orphaned_deep_crawl" in ia_active:
        needed_cols.append("`_cf_referer`")
    cand_exprs = _ip_abuse_candidate_exprs(
        ia_active,
        w_stride=w_stride,
        exact_referer_capture=False,
        is_v2=True,
        row_mask=ia_row_mask,
    )
    ia_aliases = [alias for _, alias, _ in cand_exprs]
    ia_row_fields = [f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS k", *(f"{a} AS {a}" for a in ia_aliases)]
    agg_cols.extend(f"({expr}) AS {alias}" for _, alias, expr in cand_exprs)
    io_having = " OR ".join(io_having_parts)
    ia_having = " OR ".join(ia_aliases)
    agg_cols.extend([f"({io_having}) AS _is_io", f"({ia_having}) AS _is_ia"])
    io_non_empty = io_non_empty_parts[0] if len(io_non_empty_parts) == 1 else f"({' OR '.join(io_non_empty_parts)})"
    if use_branch_masks:
        io_branch_pre = f"({io_mask_expr} AND {io_non_empty})"
        ia_branch_pre = (
            f"({ia_mask_expr} AND ({ia_lowcard_pre}))"
            if (ia_mask_expr and ia_lowcard_pre)
            else (ia_mask_expr or (f"({ia_lowcard_pre})" if ia_lowcard_pre else ""))
        )
        pre_or = f"({io_branch_pre} OR {ia_branch_pre})" if ia_branch_pre else io_branch_pre
    else:
        pre_or_parts = [*io_non_empty_parts, *([ia_lowcard_pre] if ia_lowcard_pre else [])]
        pre_or = pre_or_parts[0] if len(pre_or_parts) == 1 else f"({' OR '.join(pre_or_parts)})"
    ip_hash_pre = f" AND cityHash64(assumeNotNull(client_ip)) % {stride} = 0" if stride > 1 else ""
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
    base_from = (
        f"FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{win_sample} "
        f"AND {pre_or} AND isNotNull(client_ip){ip_hash_pre}"
        f"{where_sql}"
    )
    scan_from = f"FROM (SELECT {', '.join([*inner_cols, *needed_cols])} {base_from})" if use_branch_masks else base_from
    return (
        "SELECT if(_tag = 1, 'batch_ip_outlier_candidates', 'batch_ip_abuse_candidates') AS _q, "
        f"if(_tag = 1, formatRow('JSONEachRow', {', '.join(io_row_fields)}), "
        f"formatRow('JSONEachRow', {', '.join(ia_row_fields)})) AS _r "
        "FROM ("
        "SELECT *, _tag, row_number() OVER (PARTITION BY _tag) AS _rn "
        "FROM ("
        f"SELECT {', '.join(agg_cols)} "
        f"{scan_from} "
        "GROUP BY _ip_raw "
        "HAVING _is_io OR _is_ia"
        ") "
        "ARRAY JOIN arrayFilter(x -> x != 0, [if(_is_io, toUInt8(1), toUInt8(0)), if(_is_ia, toUInt8(2), toUInt8(0))]) AS _tag"
        ") "
        f"WHERE _rn <= if(_tag = 1, {_IP_OUTLIER_CANDIDATE_LIMIT + 1}, {_IP_ABUSE_CANDIDATE_LIMIT + 1})"
    )


_IP_ABUSE_FLAG_MAP: tuple[tuple[str, str], ...] = (
    ("content_discovery", "c_cd"),
    ("credential_enumeration", "c_ce"),
    ("session_harvesting", "c_sh"),
    ("orphaned_deep_crawl", "c_od"),
)


def _parse_ip_abuse_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    parsed = _parse_single_key_candidates("ip", rows, limit=_IP_ABUSE_CANDIDATE_LIMIT)
    if parsed is None or parsed.get("ip") is None:
        return parsed
    if not any(alias in r for r in rows for _, alias in _IP_ABUSE_FLAG_MAP):
        return parsed
    matched_detectors: list[str] = []
    for det, alias in _IP_ABUSE_FLAG_MAP:
        if det not in active:
            continue
        det_ips = list(dict.fromkeys(str(r.get("k") or "") for r in rows if r.get("k") and _int(r.get(alias)) > 0))
        if det_ips:
            matched_detectors.append(det)
            parsed[alias] = det_ips
    if not matched_detectors:
        return None
    parsed["active"] = matched_detectors
    return parsed


def _build_ip_abuse_active_probe(
    missing_status: set[str],
    ip_cands: list[str],
    *,
    filter_clause: str,
) -> tuple[str, dict[str, Any]] | None:
    """Exact status-only probe over candidate IPs to confirm absent detectors on sampled windows."""
    probe_dets = missing_status & {"content_discovery", "credential_enumeration"}
    if not probe_dets or not ip_cands:
        return None
    table = request_facts_read_table()
    if table != REQUEST_FACTS_V2_TABLE:
        return None
    statuses: list[str] = []
    inner_aggs: list[str] = []
    outer_aggs: list[str] = []
    if "content_discovery" in probe_dets:
        statuses.append("404")
        inner_aggs.append("(countIf(`_cf_status` = 404) >= 20) AS c_cd")
        outer_aggs.append("max(c_cd) AS c_cd")
    if "credential_enumeration" in probe_dets:
        statuses.extend(("401", "403"))
        inner_aggs.append("(countIf(`_cf_status` IN (401, 403)) >= 20) AS c_ce")
        outer_aggs.append("max(c_ce) AS c_ce")
    status_pre = f"`_cf_status` = {statuses[0]}" if len(statuses) == 1 else f"`_cf_status` IN ({', '.join(statuses)})"
    params: dict[str, Any] = {}
    ip_pre = _ip_candidate_in_clause(ip_cands, "probe_ip", params, is_v2=True)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
    sql = (
        f"/* insight:batch_ip_abuse_active_probe */ SELECT {', '.join(outer_aggs)} "
        f"FROM (SELECT {', '.join(inner_aggs)} FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} AND event_timestamp < {window_end:DateTime64(3)} "
        f"AND {status_pre} AND isNotNull(client_ip) AND ({ip_pre}){where_sql} "
        "GROUP BY client_ip)"
    )
    return sql, params


def _ip_abuse_projections(eff_active: set[str], *, table: str | None = None) -> list[tuple[str, str]]:
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    proj: list[tuple[str, str]] = [
        ("_ip_raw", "assumeNotNull(client_ip)") if is_v2 else ("ip", _column_expr("ip", target))
    ]
    if eff_active & {"content_discovery", "credential_enumeration", "orphaned_deep_crawl"}:
        proj.append(("url", COLUMNS["url"]))
    if eff_active & {"content_discovery", "credential_enumeration"}:
        proj.append(("status", "`_cf_status`" if is_v2 else "custom_fields['status']"))
    if "credential_enumeration" in eff_active:
        proj.append(("is_auth", _AUTH_URL_PRED))
    if "session_harvesting" in eff_active:
        proj.append(("edge_sid", "`_cf_edge_sid`" if is_v2 else COLUMNS["edge_sid"]))
    if "orphaned_deep_crawl" in eff_active:
        proj.append(("referer", "`_cf_referer`" if is_v2 else COLUMNS["referer"]))
        proj.append(("capture_v1", "capture_v1"))
    return proj


def _build_ip_abuse(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    baseline_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    verified_active: set[str] | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    ip_key = "_ip_raw" if is_v2 else "ip"
    st_404 = "status = 404" if is_v2 else "status = '404'"
    st_denied = "status IN (401, 403)" if is_v2 else "status IN ('401', '403')"
    stride = max(1, row_sample_stride)
    ip_hash_expr = "assumeNotNull(client_ip)" if is_v2 else ip_expr
    ip_hash_pre = f"{ip_not_empty} AND cityHash64({ip_hash_expr}) % {stride} = 0" if stride > 1 else ""
    ip_cands = candidates.get("ip") if candidates is not None else None
    prewhere_clause = (
        _ip_candidate_in_clause(ip_cands, "cand_ip", candidate_params, is_v2=is_v2)
        if isinstance(ip_cands, list) and ip_cands
        else ""
    )
    if is_v2 and prewhere_clause:
        prewhere_clause = f"isNotNull(client_ip) AND ({prewhere_clause})"
    use_window_split = bool(prewhere_clause and window_start is not None)
    w_stride = _window_sample_stride(window_hours)
    cand_active = candidates.get("active") if (use_window_split and candidates is not None) else None
    if use_window_split and verified_active is not None:
        eff_active = (active & verified_active) or active
    elif w_stride == 1 and isinstance(cand_active, list):
        eff_active = (active & set(cand_active)) or active
    else:
        eff_active = active

    flag_by_det = dict(_IP_ABUSE_FLAG_MAP)
    ip_cand_set = set(ip_cands) if isinstance(ip_cands, list) else set()
    det_ip_lists: dict[str, list[str]] = {}
    det_in_exprs: dict[str, str] = {}
    if use_window_split and w_stride == 1 and isinstance(ip_cands, list) and ip_cands and candidates is not None:
        if any(alias in candidates for _, alias in _IP_ABUSE_FLAG_MAP):
            for det in sorted(eff_active):
                alias = flag_by_det[det]
                raw_det_ips = candidates.get(alias)
                if isinstance(raw_det_ips, list) and raw_det_ips:
                    dedup_ips = [ip for ip in dict.fromkeys(raw_det_ips) if ip in ip_cand_set]
                    if dedup_ips:
                        det_ip_lists[det] = dedup_ips
                    else:
                        det_ip_lists[det] = ip_cands
                else:
                    det_ip_lists[det] = ip_cands
            if any(set(ips) < ip_cand_set for ips in det_ip_lists.values()):
                for det in sorted(eff_active):
                    ips = det_ip_lists[det]
                    if set(ips) < ip_cand_set:
                        det_in_exprs[det] = _ip_candidate_in_clause(
                            ips, f"cand_{flag_by_det[det]}", candidate_params, is_v2=is_v2
                        )
            else:
                det_ip_lists = {}

    def _det_rm(det: str) -> str:
        return f"_in_{flag_by_det[det]} AND " if det in det_in_exprs else ""

    proj = _ip_abuse_projections(eff_active, table=table)
    if det_in_exprs:
        proj = [
            (
                alias,
                f"if({det_in_exprs['credential_enumeration']}, {_AUTH_URL_PRED}, 0)"
                if alias == "is_auth" and "credential_enumeration" in det_in_exprs
                else expr,
            )
            for alias, expr in proj
        ]
        for det in sorted(det_in_exprs):
            proj.append((f"_in_{flag_by_det[det]}", det_in_exprs[det]))
    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    sel = [ip_key]
    out_aliases: list[str] = []
    pre_having = _ip_abuse_pre_having(eff_active, is_v2=is_v2)
    having: list[str] = []

    if "content_discovery" in eff_active:
        cd_rm = _det_rm("content_discovery")
        sel.extend(
            [
                f"countIf(is_w AND {cd_rm}url != '' AND {st_404}) AS cd_w_404",
                f"countIf(is_w AND {cd_rm}url != '') AS cd_w_total",
                f"uniqCombinedIf(url, is_w AND {cd_rm}url != '' AND {st_404}) AS cd_w_distinct",
                "toUInt64(0) AS cd_b_404"
                if use_window_split
                else f"countIf(is_b AND url != '' AND {st_404}){b_scale} AS cd_b_404",
            ]
        )
        out_aliases.extend(["cd_w_404", "cd_w_total", "cd_w_distinct", "cd_b_404"])
        having.append("(cd_w_404 >= 20 AND cd_w_404 * 1.0 / nullIf(cd_w_total, 0) >= 0.7 AND cd_w_distinct >= 15)")
    if "credential_enumeration" in eff_active:
        ce_rm = _det_rm("credential_enumeration")
        sel.extend(
            [
                f"countIf(is_w AND {ce_rm}is_auth AND {st_denied}) AS ce_w_denied",
                f"countIf(is_w AND {ce_rm}is_auth) AS ce_w_attempts",
                f"uniqCombinedIf(url, is_w AND {ce_rm}is_auth) AS ce_w_paths",
                "toUInt64(0) AS ce_b_denied"
                if use_window_split
                else f"countIf(is_b AND is_auth AND {st_denied}){b_scale} AS ce_b_denied",
            ]
        )
        out_aliases.extend(["ce_w_denied", "ce_w_attempts", "ce_w_paths", "ce_b_denied"])
        if use_window_split:
            having.append("(ce_w_denied >= 20 AND ce_w_denied * 1.0 / nullIf(ce_w_attempts, 0) >= 0.5)")
        else:
            having.append(
                "(ce_w_denied >= 20 AND ce_w_denied * 1.0 / nullIf(ce_w_attempts, 0) >= 0.5 "
                "AND ce_w_denied > ce_b_denied / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3 + 5)"
            )
    if "session_harvesting" in eff_active:
        sh_rm = _det_rm("session_harvesting")
        sel.extend(
            [
                f"uniqCombinedIf(edge_sid, is_w AND {sh_rm}edge_sid != '') AS sh_w_sessions",
                f"countIf(is_w AND {sh_rm}edge_sid != '') AS sh_w_reqs",
                "toUInt64(0) AS sh_b_sessions"
                if use_window_split
                else "uniqCombinedIf(edge_sid, is_b AND edge_sid != '') AS sh_b_sessions",
            ]
        )
        out_aliases.extend(["sh_w_sessions", "sh_w_reqs", "sh_b_sessions"])
        having.append(
            "(sh_w_sessions >= 20)"
            if use_window_split
            else "(sh_w_sessions >= 20 AND sh_w_sessions > sh_b_sessions * 2 + 10)"
        )
    if "orphaned_deep_crawl" in eff_active:
        od_rm = _det_rm("orphaned_deep_crawl")
        sel.extend(
            [
                f"countIf(is_w AND {od_rm}{_DEEP_URL_PROVEN}) AS od_w_reqs",
                f"uniqCombinedIf(url, is_w AND {od_rm}{_DEEP_URL_PROVEN}) AS od_w_distinct",
                f"countIf(is_w AND {od_rm}{_DEEP_URL_LEGACY}) AS od_w_legacy_rows",
                # Skip hashing proven URLs a second time when no capture_v1 = 0 legacy rows exist.
                f"if(od_w_legacy_rows > 0, od_w_distinct + uniqCombinedIf(url, is_w AND {od_rm}{_DEEP_URL_LEGACY}), od_w_distinct) AS od_w_possible_distinct",
                "toUInt64(0) AS od_b_reqs"
                if use_window_split
                else f"countIf(is_b AND {_DEEP_URL_PROVEN}){b_scale} AS od_b_reqs",
                "toUInt64(0) AS od_b_legacy_rows"
                if use_window_split
                else f"countIf(is_b AND {_DEEP_URL_LEGACY}){b_scale} AS od_b_legacy_rows",
            ]
        )
        out_aliases.extend(
            [
                "od_w_reqs",
                "od_w_distinct",
                "od_w_legacy_rows",
                "od_w_possible_distinct",
                "od_b_reqs",
                "od_b_legacy_rows",
            ]
        )
        having.append("((od_w_reqs + od_w_legacy_rows) >= 50 AND od_w_possible_distinct >= 10)")

    def _wrap_ip_abuse_sql(cte_sql: str) -> str:
        inner = f"SELECT {', '.join(sel)} FROM base GROUP BY {ip_key} HAVING {' OR '.join(having)}"
        if not is_v2:
            return f"{cte_sql} {inner}"
        outer_cols = ", ".join([f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS ip", *out_aliases])
        return f"{cte_sql} SELECT {outer_cols} FROM ({inner})"

    if use_window_split:
        win_prewhere = prewhere_clause
        if eff_active <= {"session_harvesting", "orphaned_deep_crawl"}:
            lowcard_win_pre = _ip_abuse_lowcard_prewhere(eff_active, is_v2=is_v2)
            if lowcard_win_pre:
                win_prewhere = (
                    f"({lowcard_win_pre}) AND ({prewhere_clause})"
                    if is_v2
                    else f"({prewhere_clause}) AND ({lowcard_win_pre})"
                )
        elif det_in_exprs:
            sh_od_active = eff_active & {"session_harvesting", "orphaned_deep_crawl"}
            cd_ce_active = eff_active & {"content_discovery", "credential_enumeration"}
            cd_ce_ips = list(
                dict.fromkeys(
                    ip for d in ("content_discovery", "credential_enumeration") for ip in det_ip_lists.get(d, [])
                )
            )
            if sh_od_active and cd_ce_active and cd_ce_ips and set(cd_ce_ips) < ip_cand_set:
                sh_od_lowcard = _ip_abuse_lowcard_prewhere(sh_od_active, is_v2=is_v2)
                if len(cd_ce_active) == 1:
                    cd_ce_expr = det_in_exprs[next(iter(cd_ce_active))]
                else:
                    cd_ce_expr = _ip_candidate_in_clause(cd_ce_ips, "cand_cdce", candidate_params, is_v2=is_v2)
                if sh_od_lowcard:
                    combined_win_pre = f"(({sh_od_lowcard}) OR ({cd_ce_expr}))"
                    win_prewhere = (
                        f"{combined_win_pre} AND ({prewhere_clause})"
                        if is_v2
                        else f"({prewhere_clause}) AND {combined_win_pre}"
                    )
        win_row_filter = "" if is_v2 else ip_not_empty
        if det_in_exprs:
            det_where_parts: list[str] = []
            if "content_discovery" in eff_active:
                det_where_parts.append(
                    f"if({det_in_exprs['content_discovery']}, url != '', 0)"
                    if "content_discovery" in det_in_exprs
                    else "url != ''"
                )
            if "credential_enumeration" in eff_active:
                det_where_parts.append(
                    f"if({det_in_exprs['credential_enumeration']}, {_AUTH_URL_PRED}, 0)"
                    if "credential_enumeration" in det_in_exprs
                    else _AUTH_URL_PRED
                )
            if "session_harvesting" in eff_active:
                sh_pred = "`_cf_edge_sid` != ''" if is_v2 else "custom_fields['edge_sid'] != ''"
                det_where_parts.append(
                    f"if({det_in_exprs['session_harvesting']}, {sh_pred}, 0)"
                    if "session_harvesting" in det_in_exprs
                    else sh_pred
                )
            if "orphaned_deep_crawl" in eff_active:
                ref_col = "`_cf_referer`" if is_v2 else "custom_fields['referer']"
                od_pred = f"{_DEEP_URL_PATH} AND {ref_col} IN ('', '-')"
                det_where_parts.append(
                    f"if({det_in_exprs['orphaned_deep_crawl']}, {od_pred}, 0)"
                    if "orphaned_deep_crawl" in det_in_exprs
                    else od_pred
                )
            if det_where_parts:
                det_where_sql = " OR ".join(det_where_parts)
                win_row_filter = det_where_sql if is_v2 else f"{ip_not_empty} AND ({det_where_sql})"
        elif "content_discovery" not in eff_active:
            win_pred = _ip_abuse_materialized_prefilter(eff_active, allow_non_denied_auth=True, is_v2=is_v2)
            if win_pred:
                win_row_filter = win_pred if is_v2 else f"{ip_not_empty} AND ({win_pred})"
        cte, source = _base_cte(
            "ip_abuse",
            proj,
            window_only=True,
            row_filter=win_row_filter,
            prewhere_clause=win_prewhere,
            filter_clause=filter_clause,
            window_start=window_start,
            window_end=window_end,
            table=table,
        )
        return _wrap_ip_abuse_sql(cte), source

    if prewhere_clause:
        # Filter only baseline rows with materialized predicates; window rows need full request totals.
        prefilter = _ip_abuse_materialized_prefilter(eff_active, is_v2=is_v2)
        row_filter = (
            f"{'' if is_v2 else f'{ip_not_empty} AND '}(event_timestamp >= {{window_start:DateTime64(3)}} OR ({prefilter}))"
            if prefilter and window_start is not None
            else ("" if is_v2 else ip_not_empty)
        )
    else:
        lowcard_pre = _ip_abuse_lowcard_prewhere(eff_active, is_v2=is_v2)
        if ip_hash_pre:
            lowcard_pre = (
                f"{lowcard_pre} AND ({ip_hash_pre})"
                if (is_v2 and lowcard_pre)
                else (f"{ip_hash_pre} AND ({lowcard_pre})" if lowcard_pre else ip_hash_pre)
            )
        prefilter = _ip_abuse_materialized_prefilter(eff_active, is_v2=is_v2)
        fallback_filter = f"{ip_not_empty} AND ({prefilter})" if prefilter else ip_not_empty
        ip_abuse_win_from = _window_from(
            filter_clause=filter_clause, row_filter=fallback_filter, prewhere_clause=lowcard_pre, table=table
        )
        win_ips = f"SELECT client_ip {ip_abuse_win_from} GROUP BY client_ip HAVING {' OR '.join(pre_having)}"
        row_filter = f"{ip_not_empty} AND client_ip IN ({win_ips})"
        prewhere_clause = ip_hash_pre or (ip_not_empty if is_v2 else "")
    cte, source = _base_cte(
        "ip_abuse",
        proj,
        row_filter=row_filter,
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
    )
    return _wrap_ip_abuse_sql(cte), source


def _build_ip_abuse_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """Enrich window-qualifying `ip_abuse` IPs with `[baseline_start, window_start)` metrics."""
    qual_ips = sorted({str(r.get("ip") or "") for r in win_rows if r.get("ip")})
    if not qual_ips or baseline_hours <= 0:
        return None
    base_active: set[str] = set()
    if "content_discovery" in active and any(
        _int(r.get("cd_w_404")) >= 20
        and _int(r.get("cd_w_total")) > 0
        and (_int(r.get("cd_w_404")) / _int(r.get("cd_w_total"))) >= 0.7
        and _int(r.get("cd_w_distinct")) >= 15
        for r in win_rows
    ):
        base_active.add("content_discovery")
    if "credential_enumeration" in active and any(
        _int(r.get("ce_w_denied")) >= 20
        and _int(r.get("ce_w_attempts")) > 0
        and (_int(r.get("ce_w_denied")) / _int(r.get("ce_w_attempts"))) >= 0.5
        for r in win_rows
    ):
        base_active.add("credential_enumeration")
    if "session_harvesting" in active and any(_int(r.get("sh_w_sessions")) >= 20 for r in win_rows):
        base_active.add("session_harvesting")
    if "orphaned_deep_crawl" in active and any(
        _int(r.get("od_w_reqs")) >= 50 and _int(r.get("od_w_distinct")) >= 10 for r in win_rows
    ):
        base_active.add("orphaned_deep_crawl")
    if not base_active:
        return None

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_key = "_ip_raw" if is_v2 else "ip"
    st_404 = "status = 404" if is_v2 else "status = '404'"
    st_denied = "status IN (401, 403)" if is_v2 else "status IN ('401', '403')"
    b_stride, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    base_params: dict[str, Any] = {}
    ip_pre = _ip_candidate_in_clause(qual_ips, "qual_ip", base_params, is_v2=is_v2)
    lowcard_pre = _ip_abuse_lowcard_prewhere(base_active, is_v2=is_v2)
    prefilter = _ip_abuse_materialized_prefilter(base_active, is_v2=is_v2)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)

    proj = _ip_abuse_projections(base_active, table=table)
    raw_proj = ", ".join(f"{expr} AS {alias}" for alias, expr in proj)
    where_parts = (
        ([batch_fence] if batch_fence else [])
        + ([f"({filter_clause})"] if filter_clause else [])
        + ([f"({prefilter})"] if prefilter else [])
    )
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
    if is_v2:
        pre_extra = f" AND ({lowcard_pre})" if lowcard_pre else ""
        pre_extra += f" AND isNotNull(client_ip) AND ({ip_pre})"
    else:
        pre_extra = f" AND ({ip_pre})"
        if lowcard_pre:
            pre_extra += f" AND ({lowcard_pre})"
    raw_sql = (
        f"SELECT {raw_proj} FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause}{pre_extra}{where_sql}"
    )

    sel = [ip_key]
    out_aliases: list[str] = []
    if "content_discovery" in base_active:
        sel.append(f"countIf(url != '' AND {st_404}){b_scale} AS cd_b_404")
        out_aliases.append("cd_b_404")
    if "credential_enumeration" in base_active:
        sel.append(f"countIf(is_auth AND {st_denied}){b_scale} AS ce_b_denied")
        out_aliases.append("ce_b_denied")
    if "session_harvesting" in base_active:
        sel.append("uniqCombinedIf(edge_sid, edge_sid != '') AS sh_b_sessions")
        out_aliases.append("sh_b_sessions")
    if "orphaned_deep_crawl" in base_active:
        sel.append(f"countIf({_DEEP_URL_PROVEN}){b_scale} AS od_b_reqs")
        sel.append(f"countIf({_DEEP_URL_LEGACY}){b_scale} AS od_b_legacy_rows")
        out_aliases.extend(["od_b_reqs", "od_b_legacy_rows"])
    inner = f"SELECT {', '.join(sel)} FROM base GROUP BY {ip_key}"
    if is_v2:
        outer_cols = ", ".join([f"{_v2_nonnull_ip_format_sql('_ip_raw')} AS ip", *out_aliases])
        return (
            f"/* insight:batch_ip_abuse_baseline */ WITH base AS ({raw_sql}) SELECT {outer_cols} FROM ({inner})",
            base_params,
        )
    return (
        f"/* insight:batch_ip_abuse_baseline */ WITH base AS ({raw_sql}) {inner}",
        base_params,
    )


def _build_ip_abuse_legacy_referer(
    win_rows: list[dict[str, Any]],
    *,
    filter_clause: str,
) -> tuple[str, dict[str, Any]] | None:
    """Resolve exact window deep-crawl counts only for IPs with legacy `capture_v1 = 0` rows."""
    legacy_ips = sorted(
        {str(r.get("ip") or "") for r in win_rows if r.get("ip") and _int(r.get("od_w_legacy_rows")) > 0}
    )
    if not legacy_ips:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    params: dict[str, Any] = {}
    ip_pre = _ip_candidate_in_clause(legacy_ips, "leg_w_ip", params, is_v2=is_v2)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    exact_deep = (
        f"{_DEEP_URL_PATH} AND (custom_fields['referer'] = '-' "
        f"OR (custom_fields['referer'] = '' AND (bitAnd(capture_v1, {_REFERER_CAPTURE_MASK}) != 0 "
        "OR multiIf(capture_v1 = 0, mapContains(custom_fields, 'referer'), toUInt8(0)) != 0)))"
    )
    where_parts = (
        ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else []) + [exact_deep]
    )
    sql = (
        f"/* insight:batch_ip_abuse_legacy_referer */ SELECT {ip_expr} AS ip, "
        f"count() AS od_w_reqs, uniqCombined(url) AS od_w_distinct "
        f"FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} AND event_timestamp < {window_end:DateTime64(3)} "
        f"AND ({ip_pre}) AND custom_fields['referer'] IN ('', '-') "
        f"WHERE {' AND '.join(where_parts)} GROUP BY {ip_expr}"
    )
    return sql, params


def _build_ip_abuse_baseline_legacy_referer(
    rows: list[dict[str, Any]],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """Resolve exact baseline legacy deep-crawl counts only for IPs with `capture_v1 = 0` baseline rows."""
    legacy_ips = sorted({str(r.get("ip") or "") for r in rows if r.get("ip") and _int(r.get("od_b_legacy_rows")) > 0})
    if not legacy_ips or baseline_hours <= 0:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    params: dict[str, Any] = {}
    ip_pre = _ip_candidate_in_clause(legacy_ips, "leg_b_ip", params, is_v2=is_v2)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    where_parts = (
        ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else []) + [_DEEP_URL_PATH]
    )
    sql = (
        f"/* insight:batch_ip_abuse_baseline_legacy_referer */ SELECT {ip_expr} AS ip, "
        f"countIf(mapContains(custom_fields, 'referer')){b_scale} AS od_b_legacy_confirmed "
        f"FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} AND ({ip_pre}) "
        "AND capture_v1 = 0 AND custom_fields['referer'] = '' "
        f"WHERE {' AND '.join(where_parts)} GROUP BY {ip_expr}"
    )
    return sql, params


def _extract_ip_abuse(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    cd: list[tuple[str, int, int, int, int]] = []
    ce: list[tuple[str, int, int, int, int]] = []
    sh: list[tuple[str, int, int, int]] = []
    od: list[tuple[str, int, int, int, float, float]] = []
    b_scale = max(baseline_hours, 1.0)

    for r in rows:
        ip = str(r.get("ip") or "")
        if "content_discovery" in active:
            w404, wtot, wdist, b404 = (
                _int(r.get("cd_w_404")),
                _int(r.get("cd_w_total")),
                _int(r.get("cd_w_distinct")),
                _int(r.get("cd_b_404")),
            )
            if w404 >= 20 and wtot > 0 and (w404 / wtot) >= 0.7 and wdist >= 15:
                cd.append((ip, w404, wtot, wdist, b404))
        if "credential_enumeration" in active:
            wd, wa, wp, bd = (
                _int(r.get("ce_w_denied")),
                _int(r.get("ce_w_attempts")),
                _int(r.get("ce_w_paths")),
                _int(r.get("ce_b_denied")),
            )
            if wd >= 20 and wa > 0 and (wd / wa) >= 0.5 and wd > (bd / b_scale * window_hours * 3 + 5):
                ce.append((ip, wd, wa, wp, bd))
        if "session_harvesting" in active:
            ws, wr, bs = _int(r.get("sh_w_sessions")), _int(r.get("sh_w_reqs")), _int(r.get("sh_b_sessions"))
            if ws >= 20 and ws > bs * 2 + 10:
                sh.append((ip, ws, wr, bs))
        if "orphaned_deep_crawl" in active:
            wr, wd, br = _int(r.get("od_w_reqs")), _int(r.get("od_w_distinct")), _int(r.get("od_b_reqs"))
            if wr >= 50 and wd >= 10:
                rpu = wr / max(float(wd), 1.0)
                surge = wr / max(br / b_scale * window_hours, 1.0)
                od.append((ip, wr, wd, br, rpu, surge))

    if "content_discovery" in active:
        out["content_discovery"] = sorted(cd, key=lambda x: x[1], reverse=True)[:15]
    if "credential_enumeration" in active:
        out["credential_enumeration"] = sorted(ce, key=lambda x: x[1], reverse=True)[:15]
    if "session_harvesting" in active:
        out["session_harvesting"] = sorted(sh, key=lambda x: x[1], reverse=True)[:15]
    if "orphaned_deep_crawl" in active:
        out["orphaned_deep_crawl"] = sorted(od, key=lambda x: x[1], reverse=True)[:15]
    return out


def _build_origin_perf_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    win_from = _window_from(
        filter_clause=filter_clause,
        row_filter="isNotNull(`_cf_ottfb`)"
        if is_v2
        else f"custom_fields['ottfb'] != '' AND {COLUMNS['ottfb']} IS NOT NULL",
        table=table,
    )
    return f"/* insight:batch_origin_perf_candidates */ SELECT 1 AS ok FROM (SELECT 1 {win_from} LIMIT 10) HAVING count() >= 10"


def _parse_origin_perf_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    if not rows:
        return None
    if "n" in rows[0] and _int(rows[0].get("n")) < 10:
        return None
    return {}


def _build_origin_perf(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    proj = [
        ("ottfb", _column_expr("ottfb", table)),
        ("oconnect_ms", _column_expr("oconnect_ms", table)),
    ]
    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    cte, source = _base_cte(
        "origin_perf",
        proj,
        row_filter="ottfb IS NOT NULL",
        prewhere_clause="isNotNull(`_cf_ottfb`)" if is_v2 else "custom_fields['ottfb'] != ''",
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        split_batch_fence=True,
    )
    read_ms = "greatest(ottfb / 1000.0 - oconnect_ms, 0)"
    has_conn = "oconnect_ms IS NOT NULL"
    sql = (
        f"{cte} SELECT toUInt8(1) AS g_url, '' AS w_url, "
        f"{_P95}(ottfb, is_w) / 1000.0 AS w_p95, {_P95}(ottfb, is_b) / 1000.0 AS b_p95, "
        f"countIf(is_w){w_scale} AS w_reqs, round(w_p95, 1) AS url_p95_ms, "
        f"{_P95}(oconnect_ms, is_w AND {has_conn}) AS w_conn, {_P95}(oconnect_ms, is_b AND {has_conn}) AS b_conn, "
        f"{_P95}({read_ms}, is_w AND {has_conn}) AS w_read, {_P95}({read_ms}, is_b AND {has_conn}) AS b_read, "
        f"countIf(is_w AND {has_conn}){w_scale} AS ts_w_total, countIf(is_b AND {has_conn}){b_scale} AS ts_b_total "
        "FROM base"
    )
    return sql, source


def _build_origin_perf_urls(
    *,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    proj = [
        ("ottfb", _column_expr("ottfb", table)),
        ("url", COLUMNS["url"]),
    ]
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    cte, source = _base_cte(
        "origin_perf_urls",
        proj,
        window_only=True,
        row_filter="ottfb IS NOT NULL",
        prewhere_clause="isNotNull(`_cf_ottfb`)" if is_v2 else "custom_fields['ottfb'] != ''",
        filter_clause=filter_clause,
        window_sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
        split_batch_fence=True,
    )
    sql = (
        f"{cte} SELECT toUInt8(0) AS g_url, url AS w_url, "
        "quantileTDigest(0.95)(ottfb) / 1000.0 AS w_p95, CAST(NULL AS Nullable(Float64)) AS b_p95, "
        f"count(){w_scale} AS w_reqs, round(w_p95, 1) AS url_p95_ms, "
        "CAST(NULL AS Nullable(Float64)) AS w_conn, CAST(NULL AS Nullable(Float64)) AS b_conn, "
        "CAST(NULL AS Nullable(Float64)) AS w_read, CAST(NULL AS Nullable(Float64)) AS b_read, "
        "CAST(0 AS UInt64) AS ts_w_total, CAST(0 AS UInt64) AS ts_b_total "
        "FROM base WHERE is_w GROUP BY url HAVING w_reqs >= 10 ORDER BY url_p95_ms DESC LIMIT 10"
    )
    return sql, source


def _extract_origin_perf(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    overall: dict[str, Any] | None = None
    url_rows: list[dict[str, Any]] = []
    for r in rows:
        if _int(r.get("g_url")) == 1:
            overall = r
        else:
            url_rows.append(r)

    spike: list[tuple[str, float, float, float, int]] = []
    ts: list[tuple[float, float, float, float, int, int]] = []
    if overall is not None:
        o_w, o_b = _opt_float(overall.get("w_p95")), _opt_float(overall.get("b_p95"))
        if o_w is not None and o_b is not None and o_w > o_b * 2:
            for r in url_rows:
                reqs = _int(r.get("w_reqs"))
                if reqs >= 10:
                    spike.append((str(r.get("w_url") or ""), _float(r.get("url_p95_ms")), o_w, o_b, reqs))
            spike = sorted(spike, key=lambda x: x[1], reverse=True)[:10]

        tw, tb = _int(overall.get("ts_w_total")), _int(overall.get("ts_b_total"))
        wc, bc = _opt_float(overall.get("w_conn")), _opt_float(overall.get("b_conn"))
        wr, br = _opt_float(overall.get("w_read")), _opt_float(overall.get("b_read"))
        if tw >= 50 and tb >= 100 and wc is not None and bc is not None and wr is not None and br is not None:
            if (wc >= bc * 2 and wc - bc >= 50) or (wr >= br * 2 and wr - br >= 100):
                ts.append((wc, bc, wr, br, tw, tb))

    return {"origin_latency_spike": spike, "timeout_split": ts}


def _build_network_asn_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_count = f"count(){w_scale}"
    asn_str = "`_cf_asn`" if is_v2 else "custom_fields['asn']"
    asn_not_empty = "isNotNull(`_cf_asn`)" if is_v2 else "custom_fields['asn'] != ''"
    metro_col = "`_cf_metro`" if is_v2 else _column_expr("metro", table)
    metro_not_empty = "isNotNull(`_cf_metro`)" if is_v2 else f"{metro_col} != ''"
    has_nah = "network_asn_health" in active
    has_amp = "asn_metro_performance" in active
    has_mdd = "metro_delivery_degradation" in active
    active_count = int(has_nah) + int(has_amp) + int(has_mdd)
    if is_v2:
        nah_cond = "isNotNull(`_cf_asn`)"
        amp_cond = (
            f"{COLUMNS['country']} = 'US' AND isNotNull(`_cf_asn`) AND isNotNull(`_cf_metro`) AND `_cf_tcp_rtt` > 0"
        )
        mdd_cond = "isNotNull(`_cf_metro`) AND `_cf_delivery_rate` > 0"
        ploss_expr = "`_cf_ploss`"
        rtt_var_expr = "`_cf_rtt_var`"
        retrans_expr = "`_cf_retrans`"
        tcp_rtt_expr = "`_cf_tcp_rtt`"
    else:
        nah_cond = "custom_fields['asn'] != '' AND toInt64OrNull(custom_fields['asn']) IS NOT NULL"
        amp_cond = (
            f"{COLUMNS['country']} = 'US' AND custom_fields['asn'] != '' AND {metro_col} != '' "
            f"AND custom_fields['tcp_rtt'] != '' AND toInt64OrNull(custom_fields['asn']) IS NOT NULL "
            f"AND {COLUMNS['tcp_rtt']} > 0"
        )
        mdd_cond = f"{metro_col} != '' AND custom_fields['delivery_rate'] != '' AND {COLUMNS['delivery_rate']} > 0"
        ploss_expr = f"if(custom_fields['ploss'] != '', {COLUMNS['ploss']}, NULL)"
        rtt_var_expr = f"if(custom_fields['rtt_var'] != '', {COLUMNS['rtt_var']}, NULL)"
        retrans_expr = f"if(custom_fields['retrans'] != '', {COLUMNS['retrans']}, NULL)"
        tcp_rtt_expr = f"if(custom_fields['tcp_rtt'] != '', {COLUMNS['tcp_rtt']}, NULL)"
    if active_count == 1:
        if has_nah:
            nah_win_from = _window_from(
                filter_clause=filter_clause,
                row_filter=nah_cond,
                sample_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                table=table,
            )
            inner_k = "ifNull(toString(k_raw), '')" if is_v2 else "k_raw"
            branch = (
                f"SELECT 'nah_asn' AS kind, {inner_k} AS k, '' AS k2, w_total, w_ploss, w_jitter, w_retrans, "
                "CAST(NULL AS Nullable(Float64)) AS amp_w_med, "
                "CAST(NULL AS Nullable(Float64)) AS mdd_w_med "
                f"FROM (SELECT {asn_str} AS k_raw, {w_count} AS w_total, "
                f"avg({ploss_expr}) AS w_ploss, quantile(0.95)({rtt_var_expr}) AS w_jitter, "
                f"avg({retrans_expr}) AS w_retrans "
                f"{nah_win_from} GROUP BY k_raw HAVING w_total >= 50 "
                "AND (coalesce(w_ploss, 0) >= 0.02 OR ifNull(w_jitter, 0) >= 20000 OR coalesce(w_retrans, 0) >= 0.5) "
                f"LIMIT {_CANDIDATE_LIMIT + 1})"
            )
        elif has_amp:
            amp_win_from = _window_from(
                filter_clause=filter_clause,
                row_filter=amp_cond,
                sample_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                table=table,
            )
            inner_k = "ifNull(toString(k_raw), '')" if is_v2 else "k_raw"
            inner_k2 = "ifNull(toString(k2_raw), '')" if is_v2 else "k2_raw"
            branch = (
                f"SELECT 'amp' AS kind, {inner_k} AS k, {inner_k2} AS k2, w_total, "
                "CAST(NULL AS Nullable(Float64)) AS w_ploss, "
                "CAST(NULL AS Nullable(Float64)) AS w_jitter, "
                "CAST(NULL AS Nullable(Float64)) AS w_retrans, "
                "amp_w_med, CAST(NULL AS Nullable(Float64)) AS mdd_w_med "
                f"FROM (SELECT {asn_str} AS k_raw, {metro_col} AS k2_raw, {w_count} AS w_total, "
                f"quantile(0.50)({tcp_rtt_expr}) / 1000.0 AS amp_w_med "
                f"{amp_win_from} GROUP BY k_raw, k2_raw HAVING w_total >= 20 "
                f"AND ifNull(amp_w_med, 0) >= 20 LIMIT {_CANDIDATE_LIMIT + 1})"
            )
        else:
            mdd_win_from = _window_from(
                filter_clause=filter_clause,
                row_filter=mdd_cond,
                sample_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                table=table,
            )
            delivery_expr = (
                "`_cf_delivery_rate`"
                if is_v2
                else f"if(custom_fields['delivery_rate'] != '', {COLUMNS['delivery_rate']}, NULL)"
            )
            inner_k = "ifNull(toString(k_raw), '')" if is_v2 else "k_raw"
            branch = (
                f"SELECT 'mdd_metro' AS kind, {inner_k} AS k, '' AS k2, w_total, "
                "CAST(NULL AS Nullable(Float64)) AS w_ploss, "
                "CAST(NULL AS Nullable(Float64)) AS w_jitter, "
                "CAST(NULL AS Nullable(Float64)) AS w_retrans, "
                "CAST(NULL AS Nullable(Float64)) AS amp_w_med, mdd_w_med "
                f"FROM (SELECT {metro_col} AS k_raw, {w_count} AS w_total, "
                f"quantile(0.50)({delivery_expr}) AS mdd_w_med "
                f"{mdd_win_from} GROUP BY k_raw HAVING w_total >= 20 "
                f"AND ifNull(mdd_w_med, 0) > 0 LIMIT {_CANDIDATE_LIMIT + 1})"
            )
        return f"/* insight:batch_network_asn_candidates */ {branch}"

    row_conds: list[str] = []
    inner_cols: list[str] = [f"{asn_str} AS asn", f"{metro_col} AS metro"]
    agg_cols: list[str] = ["grouping(asn) AS g_asn", "grouping(metro) AS g_metro", "asn", "metro"]
    sets: list[str] = []
    havings: list[str] = []
    if has_nah:
        row_conds.append(f"({nah_cond})")
        inner_cols.extend(
            [
                f"({nah_cond}) AS is_nah",
                f"{ploss_expr} AS ploss",
                f"{rtt_var_expr} AS rtt_var",
                f"{retrans_expr} AS retrans",
            ]
        )
        agg_cols.extend(
            [
                f"countIf(is_nah){w_scale} AS nah_cnt",
                "avgIf(ploss, is_nah) AS nah_ploss",
                "quantileIf(0.95)(rtt_var, is_nah) AS nah_rtt_var",
                "avgIf(retrans, is_nah) AS nah_retrans",
            ]
        )
        sets.append("(asn)")
        havings.append(
            "(g_asn = 0 AND g_metro = 1 AND nah_cnt >= 50 "
            "AND (coalesce(nah_ploss, 0) >= 0.02 OR ifNull(nah_rtt_var, 0) >= 20000 OR coalesce(nah_retrans, 0) >= 0.5))"
        )
    if has_amp:
        row_conds.append(f"({amp_cond})")
        inner_cols.extend(
            [
                f"({amp_cond}) AS is_amp",
                f"{tcp_rtt_expr} AS tcp_rtt",
            ]
        )
        agg_cols.extend(
            [
                f"countIf(is_amp){w_scale} AS amp_cnt",
                "quantileIf(0.50)(tcp_rtt, is_amp) / 1000.0 AS amp_rtt_ms",
            ]
        )
        sets.append("(asn, metro)")
        havings.append("(g_asn = 0 AND g_metro = 0 AND amp_cnt >= 20 AND ifNull(amp_rtt_ms, 0) >= 20)")
    if has_mdd:
        delivery_expr = (
            "`_cf_delivery_rate`"
            if is_v2
            else f"if(custom_fields['delivery_rate'] != '', {COLUMNS['delivery_rate']}, NULL)"
        )
        row_conds.append(f"({mdd_cond})")
        inner_cols.extend([f"({mdd_cond}) AS is_mdd", f"{delivery_expr} AS delivery_rate"])
        agg_cols.extend(
            [
                f"countIf(is_mdd){w_scale} AS mdd_cnt",
                "quantileIf(0.50)(delivery_rate, is_mdd) AS mdd_rate",
            ]
        )
        sets.append("(metro)")
        havings.append("(g_asn = 1 AND g_metro = 0 AND mdd_cnt >= 20 AND ifNull(mdd_rate, 0) > 0)")

    pre_parts: list[str] = []
    if has_nah or (has_amp and not has_mdd):
        pre_parts.append(asn_not_empty)
    if has_mdd:
        pre_parts.append(metro_not_empty)
    win_prewhere = " OR ".join(pre_parts)

    win_from = _window_from(
        filter_clause=filter_clause,
        row_filter=" OR ".join(row_conds),
        prewhere_clause=win_prewhere,
        sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
    )
    w_tot_expr = (
        "multiIf(g_asn = 0 AND g_metro = 1, nah_cnt, g_asn = 0 AND g_metro = 0, amp_cnt, mdd_cnt)"
        if (has_nah and has_amp and has_mdd)
        else (
            "if(g_asn = 0 AND g_metro = 1, nah_cnt, amp_cnt)"
            if (has_nah and has_amp)
            else (
                "if(g_asn = 0 AND g_metro = 1, nah_cnt, mdd_cnt)"
                if (has_nah and has_mdd)
                else "if(g_asn = 0 AND g_metro = 0, amp_cnt, mdd_cnt)"
            )
        )
    )
    nah_ploss_out = (
        "if(g_asn = 0 AND g_metro = 1, nah_ploss, NULL) AS w_ploss"
        if has_nah
        else "CAST(NULL AS Nullable(Float64)) AS w_ploss"
    )
    nah_jitter_out = (
        "if(g_asn = 0 AND g_metro = 1, nah_rtt_var, NULL) AS w_jitter"
        if has_nah
        else "CAST(NULL AS Nullable(Float64)) AS w_jitter"
    )
    nah_retrans_out = (
        "if(g_asn = 0 AND g_metro = 1, nah_retrans, NULL) AS w_retrans"
        if has_nah
        else "CAST(NULL AS Nullable(Float64)) AS w_retrans"
    )
    amp_out = (
        "if(g_asn = 0 AND g_metro = 0, amp_rtt_ms, NULL) AS amp_w_med"
        if has_amp
        else "CAST(NULL AS Nullable(Float64)) AS amp_w_med"
    )
    mdd_out = (
        "if(g_asn = 1 AND g_metro = 0, mdd_rate, NULL) AS mdd_w_med"
        if has_mdd
        else "CAST(NULL AS Nullable(Float64)) AS mdd_w_med"
    )
    k_out = (
        "if(g_asn = 0, ifNull(toString(asn), ''), ifNull(toString(metro), '')) AS k"
        if is_v2
        else "if(g_asn = 0, asn, metro) AS k"
    )
    k2_out = (
        "if(g_asn = 0 AND g_metro = 0, ifNull(toString(metro), ''), '') AS k2"
        if is_v2
        else "if(g_asn = 0 AND g_metro = 0, metro, '') AS k2"
    )
    sql = (
        "/* insight:batch_network_asn_candidates */ "
        "SELECT multiIf(g_asn = 0 AND g_metro = 1, 'nah_asn', g_asn = 0 AND g_metro = 0, 'amp', 'mdd_metro') AS kind, "
        f"{k_out}, {k2_out}, "
        f"{w_tot_expr} AS w_total, {nah_ploss_out}, {nah_jitter_out}, {nah_retrans_out}, {amp_out}, {mdd_out} "
        f"FROM (SELECT {', '.join(agg_cols)} "
        f"FROM (SELECT {', '.join(inner_cols)} {win_from}) "
        f"GROUP BY GROUPING SETS ({', '.join(sets)}) "
        f"HAVING {' OR '.join(havings)}) "
        f"LIMIT {_CANDIDATE_LIMIT + 1} BY kind"
    )
    return sql


def _pack_asn_metro_u64(asn: int, metro: int) -> int:
    return (asn << 32) | metro


def _id_ch_type(count: int) -> str:
    return "UInt16" if count <= 65535 else "UInt32"


def _int_le_threshold_exclusive_int64(thresh: float) -> int | None:
    """Return ``floor(thresh) + 1`` for integer ``tcp_rtt > 0`` comparison ``tcp_rtt < bound``, keeping 0 as miss sentinel."""
    if not math.isfinite(thresh) or thresh > 0xFFFFFFFF:
        return None
    if thresh < 1.0:
        return 1
    return math.floor(thresh) + 1


def _int_ge_threshold_int64(thresh: float) -> int | None:
    """Return ``ceil(thresh)`` for exact integer ``delivery_rate >= bound`` comparison up to ``2**53``."""
    if not math.isfinite(thresh) or thresh <= 0.0 or thresh > (1 << 53):
        return None
    return math.ceil(thresh)


def _build_network_asn_phase2_specs(
    active: set[str],
    win_rows: list[dict[str, Any]],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[dict[str, tuple[str, dict[str, Any]]], set[str]]:
    """Build narrow baseline-only Phase 2 queries for non-empty non-overflow ``network_asn`` detectors."""
    if baseline_hours <= 0:
        return {}, set()
    nah_rows = [r for r in win_rows if r.get("kind") == "nah_asn" and r.get("k")]
    amp_rows = [r for r in win_rows if r.get("kind") == "amp" and r.get("k") and r.get("k2")]
    mdd_rows = [r for r in win_rows if r.get("kind") == "mdd_metro" and r.get("k")]

    overflow: set[str] = set()
    specs: dict[str, tuple[str, dict[str, Any]]] = {}
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    fence_parts = [batch_fence] if batch_fence else []
    where_base = [*fence_parts, *([f"({filter_clause})"] if filter_clause else [])]
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    base_range = (
        f"PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause}"
    )

    enabled: dict[str, dict[str, Any]] = {}
    with_defs: list[str] = []
    if "network_asn_health" in active and nah_rows:
        if len(nah_rows) > _CANDIDATE_LIMIT:
            overflow.add("network_asn_health")
        else:
            nah_asns = list(dict.fromkeys(str(r["k"]) for r in nah_rows))
            ploss_set = {str(r["k"]) for r in nah_rows if (_opt_float(r.get("w_ploss")) or 0.0) >= 0.02}
            jitter_set = {str(r["k"]) for r in nah_rows if (_opt_float(r.get("w_jitter")) or 0.0) >= 20000}
            retrans_set = {str(r["k"]) for r in nah_rows if (_opt_float(r.get("w_retrans")) or 0.0) >= 0.5}
            valid_nah_asns = [
                a for a in nah_asns if not is_v2 or ((v := _parse_int(a)) is not None and 0 <= v <= 0xFFFFFFFF)
            ]
            if valid_nah_asns:
                enabled["network_asn_health"] = {
                    "asns": valid_nah_asns,
                    "ploss_set": ploss_set,
                    "jitter_set": jitter_set,
                    "retrans_set": retrans_set,
                }

    if "asn_metro_performance" in active and amp_rows:
        if len(amp_rows) > _CANDIDATE_LIMIT:
            overflow.add("asn_metro_performance")
        else:
            amp_params: dict[str, Any] = {}
            amp_thresh_by_pair: dict[tuple[Any, Any], float] = {}
            for r in amp_rows:
                w_med = _opt_float(r.get("amp_w_med"))
                if w_med is None or not math.isfinite(w_med) or w_med <= 20.0:
                    continue
                thresh_us = min(w_med / 1.5, w_med - 20.0) * 1000.0 * (1.0 + 1e-6)
                if not math.isfinite(thresh_us) or thresh_us <= 0.0:
                    continue
                if is_v2:
                    ai = _parse_int(r.get("k"))
                    mi = _parse_int(r.get("k2"))
                    if ai is not None and mi is not None and 0 <= ai <= 0xFFFFFFFF and 0 <= mi <= 0xFFFFFFFF:
                        pair_k: tuple[Any, Any] = (ai, mi)
                        if pair_k not in amp_thresh_by_pair or thresh_us > amp_thresh_by_pair[pair_k]:
                            amp_thresh_by_pair[pair_k] = thresh_us
                else:
                    pair_s: tuple[Any, Any] = (str(r["k"]), str(r["k2"]))
                    if pair_s not in amp_thresh_by_pair or thresh_us > amp_thresh_by_pair[pair_s]:
                        amp_thresh_by_pair[pair_s] = thresh_us
            if amp_thresh_by_pair:
                amp_zip_rows = [(a, m, t) for (a, m), t in amp_thresh_by_pair.items()]
                if is_v2:
                    # Keep raw Nullable columns in equality PREWHERE predicates so bloom_filter skip indexes trigger.
                    amp_non_null = f"{COLUMNS['country']} = 'US' AND isNotNull(`_cf_asn`) AND isNotNull(`_cf_metro`)"
                    asn_pre_col = "`_cf_asn`"
                    metro_pre_col = "`_cf_metro`"
                else:
                    amp_non_null = (
                        f"{COLUMNS['country']} = 'US' AND custom_fields['asn'] != '' AND custom_fields['metro'] != ''"
                    )
                    asn_pre_col = "custom_fields['asn']"
                    metro_pre_col = "custom_fields['metro']"
                if len(amp_zip_rows) == 1:
                    a0, m0, t0 = amp_zip_rows[0]
                    asn_ch_type, metro_ch_type = ("UInt32", "UInt32") if is_v2 else ("String", "String")
                    amp_params["amp_b_p_a_0"] = a0
                    amp_params["amp_b_p_m_0"] = m0
                    amp_pred = (
                        f"{amp_non_null} AND {asn_pre_col} = {{amp_b_p_a_0:{asn_ch_type}}} "
                        f"AND {metro_pre_col} = {{amp_b_p_m_0:{metro_ch_type}}}"
                    )
                    if is_v2 and math.isfinite(t0) and t0 <= 0xFFFFFFFF:
                        amp_params["amp_b_t_0"] = max(0, math.floor(t0))
                        amp_thresh_info: tuple[str, ...] = ("scalar_int", "{amp_b_t_0:Int64}")
                    else:
                        amp_params["amp_b_t_0"] = t0
                        amp_thresh_info = ("scalar", "{amp_b_t_0:Float64}")
                elif is_v2:
                    packed_keys = [_pack_asn_metro_u64(a, m) for a, m, _ in amp_zip_rows]
                    int_vals = [_int_le_threshold_exclusive_int64(t) for _, _, t in amp_zip_rows]
                    packed_col = (
                        "bitOr(bitShiftLeft(toUInt64(assumeNotNull(`_cf_asn`)), 32), "
                        "toUInt64(assumeNotNull(`_cf_metro`)))"
                    )
                    thresh_keys_sql = _chunked_json_array_sql(packed_keys, "amp_b_tk", amp_params, ch_type="UInt64")
                    if all(v is not None for v in int_vals):
                        thresh_vals_sql = _chunked_json_array_sql(
                            [int(v) for v in int_vals if v is not None], "amp_b_tv", amp_params, ch_type="Int64"
                        )
                        amp_pred = (
                            f"{amp_non_null} AND "
                            f"((transform({packed_col}, {thresh_keys_sql}, {thresh_vals_sql}, toInt64(0)) AS _amp_t) > 0)"
                        )
                        amp_thresh_info = ("prewhere_int", "_amp_t")
                    else:
                        thresh_vals_sql = _chunked_json_array_sql(
                            [t for _, _, t in amp_zip_rows], "amp_b_tv", amp_params, ch_type="Float64"
                        )
                        amp_pred = (
                            f"{amp_non_null} AND "
                            f"((transform({packed_col}, {thresh_keys_sql}, {thresh_vals_sql}, 0.0) AS _amp_t) > 0.0)"
                        )
                        amp_thresh_info = ("prewhere_float", "_amp_t")
                else:
                    thresh_keys_sql = _chunked_json_zip_sql(
                        [(a, m) for a, m, _ in amp_zip_rows],
                        "amp_b_tk",
                        amp_params,
                        ch_types=("String", "String"),
                    )
                    thresh_vals_sql = _chunked_json_array_sql(
                        [t for _, _, t in amp_zip_rows],
                        "amp_b_tv",
                        amp_params,
                        ch_type="Float64",
                    )
                    amp_pred = (
                        f"{amp_non_null} AND "
                        f"((transform(({asn_pre_col}, {metro_pre_col}), {thresh_keys_sql}, {thresh_vals_sql}, 0.0) AS _amp_t) > 0.0)"
                    )
                    amp_thresh_info = ("prewhere_float", "_amp_t")
                enabled["asn_metro_performance"] = {
                    "pred": amp_pred,
                    "params": amp_params,
                    "thresh_info": amp_thresh_info,
                    "single_pair": (amp_zip_rows[0][0], amp_zip_rows[0][1]) if len(amp_zip_rows) == 1 else None,
                    "pre_pairs": [(int(a), int(m)) for a, m, _ in amp_zip_rows] if is_v2 else [],
                }

    if "metro_delivery_degradation" in active and mdd_rows:
        if len(mdd_rows) > _CANDIDATE_LIMIT:
            overflow.add("metro_delivery_degradation")
        else:
            mdd_params: dict[str, Any] = {}
            mdd_thresh_by_metro: dict[Any, float] = {}
            for r in mdd_rows:
                w_med = _opt_float(r.get("mdd_w_med"))
                if w_med is None or not math.isfinite(w_med) or w_med <= 0.0:
                    continue
                thresh = 2.0 * w_med * (1.0 - 1e-6)
                if not math.isfinite(thresh) or thresh <= 0.0:
                    continue
                if is_v2:
                    mi = _parse_int(r.get("k"))
                    if mi is not None and 0 <= mi <= 0xFFFFFFFF:
                        if mi not in mdd_thresh_by_metro or thresh < mdd_thresh_by_metro[mi]:
                            mdd_thresh_by_metro[mi] = thresh
                else:
                    ms = str(r["k"])
                    if ms not in mdd_thresh_by_metro or thresh < mdd_thresh_by_metro[ms]:
                        mdd_thresh_by_metro[ms] = thresh
            if mdd_thresh_by_metro:
                mdd_zip_rows = [(m, t) for m, t in mdd_thresh_by_metro.items()]
                mdd_id_type = ""
                if len(mdd_zip_rows) == 1:
                    m0, t0 = mdd_zip_rows[0]
                    if is_v2:
                        mdd_params["mdd_b_metro_0"] = m0
                        mdd_pred = "isNotNull(`_cf_metro`) AND `_cf_metro` = {mdd_b_metro_0:UInt32}"
                    else:
                        mdd_params["mdd_b_metro_0"] = m0
                        mdd_pred = "(custom_fields['metro'] = {mdd_b_metro_0:String})"
                    int_t0 = _int_ge_threshold_int64(t0)
                    if int_t0 is not None:
                        mdd_params["mdd_b_t_0"] = int_t0
                        mdd_thresh_info: tuple[str, ...] = ("scalar_int", "{mdd_b_t_0:Int64}")
                    else:
                        mdd_params["mdd_b_t_0"] = t0
                        mdd_thresh_info = ("scalar", "{mdd_b_t_0:Float64}")
                elif is_v2:
                    int_vals = [_int_ge_threshold_int64(t) for _, t in mdd_zip_rows]
                    mdd_keys_sql = _chunked_json_array_sql(
                        [m for m, _ in mdd_zip_rows], "mdd_b_tk", mdd_params, ch_type="UInt32"
                    )
                    if all(v is not None for v in int_vals):
                        mdd_vals_sql = _chunked_json_array_sql(
                            [int(v) for v in int_vals if v is not None], "mdd_b_tv", mdd_params, ch_type="Int64"
                        )
                        mdd_pred = (
                            "isNotNull(`_cf_metro`) AND "
                            f"((transform(assumeNotNull(`_cf_metro`), {mdd_keys_sql}, {mdd_vals_sql}, toInt64(0)) AS _mdd_t) > 0)"
                        )
                        mdd_thresh_info = ("prewhere_int", "_mdd_t")
                    else:
                        mdd_vals_sql = _chunked_json_array_sql(
                            [t for _, t in mdd_zip_rows], "mdd_b_tv", mdd_params, ch_type="Float64"
                        )
                        mdd_pred = (
                            "isNotNull(`_cf_metro`) AND "
                            f"((transform(assumeNotNull(`_cf_metro`), {mdd_keys_sql}, {mdd_vals_sql}, 0.0) AS _mdd_t) > 0.0)"
                        )
                        mdd_thresh_info = ("prewhere_float", "_mdd_t")
                else:
                    mdd_id_type = _id_ch_type(len(mdd_zip_rows))
                    int_vals = [_int_ge_threshold_int64(t) for _, t in mdd_zip_rows]
                    mdd_keys_sql = _chunked_json_array_sql(
                        [m for m, _ in mdd_zip_rows], "mdd_b_tk", mdd_params, ch_type="String"
                    )
                    mdd_ids_sql = _chunked_json_array_sql(
                        list(range(1, len(mdd_zip_rows) + 1)), "mdd_b_id", mdd_params, ch_type=mdd_id_type
                    )
                    with_defs.append(f"{mdd_keys_sql} AS _mdd_keys")
                    if all(v is not None for v in int_vals):
                        mdd_vals_sql = _chunked_json_array_sql(
                            [int(v) for v in int_vals if v is not None], "mdd_b_tv", mdd_params, ch_type="Int64"
                        )
                        mdd_thresh_info = ("v1_id_int", "_mdd_vals")
                    else:
                        mdd_vals_sql = _chunked_json_array_sql(
                            [t for _, t in mdd_zip_rows], "mdd_b_tv", mdd_params, ch_type="Float64"
                        )
                        mdd_thresh_info = ("v1_id_float", "_mdd_vals")
                    with_defs.append(f"{mdd_vals_sql} AS _mdd_vals")
                    mdd_pred = f"((transform(custom_fields['metro'], _mdd_keys, {mdd_ids_sql}, to{mdd_id_type}(0)) AS _mdd_raw_id) > 0)"
                enabled["metro_delivery_degradation"] = {
                    "pred": mdd_pred,
                    "params": mdd_params,
                    "thresh_info": mdd_thresh_info,
                    "id_type": mdd_id_type,
                    "pre_metros": [int(m) for m, _ in mdd_zip_rows] if is_v2 else [],
                }

    if not enabled:
        return specs, overflow

    where_sql = f" WHERE {' AND '.join(where_base)}" if where_base else ""
    mask_prefixes = {
        0: "nah_b_none_asn",
        1: "nah_b_ploss_asn",
        2: "nah_b_jitter_asn",
        4: "nah_b_retrans_asn",
    }

    def _build_nah_arms(info: dict[str, Any], out_params: dict[str, Any], *, combined: bool) -> list[str]:
        by_mask: dict[int, list[str]] = {}
        ploss_s: set[str] = info["ploss_set"]
        jitter_s: set[str] = info["jitter_set"]
        retrans_s: set[str] = info["retrans_set"]
        for asn in info["asns"]:
            mask = (1 if asn in ploss_s else 0) | (2 if asn in jitter_s else 0) | (4 if asn in retrans_s else 0)
            by_mask.setdefault(mask, []).append(asn)
        # Partition ASNs by metric bitmask so disjoint legs never read unused columns; cap multi-metric arms for max_query_size.
        arm_specs: list[tuple[str, list[str], bool]] = []
        if len(by_mask) > 4:
            for mask in (0, 1, 2, 4):
                if mask in by_mask:
                    arm_specs.append((mask_prefixes[mask], by_mask[mask], False))
            multi_asns = [a for m, lst in by_mask.items() if m not in mask_prefixes for a in lst]
            if multi_asns:
                arm_specs.append(("nah_b_multi_asn", multi_asns, True))
        else:
            for mask, subset in sorted(by_mask.items()):
                arm_specs.append((mask_prefixes.get(mask, f"nah_b_m{mask}_asn"), subset, False))

        total_alias = "b_total" if combined else "nah_b_total"
        zero_metro = "toUInt32(0)" if is_v2 else "''"
        arms: list[str] = []
        for prefix, subset, is_multi in arm_specs:
            if is_v2:
                asn_in = _uint_candidate_in_clause(
                    "`_cf_asn`", subset, prefix, out_params, ch_type="UInt32", max_val=0xFFFFFFFF
                )
                nah_pre = f"{base_range} AND isNotNull(`_cf_asn`) AND ({asn_in})"
                raw_cols = ["assumeNotNull(`_cf_asn`) AS asn_str"]
                gate_key = "ifNull(`_cf_asn`, toUInt32(0))"
            else:
                asn_in = _candidate_in_clause("custom_fields['asn']", subset, prefix, out_params)
                nah_pre = f"{base_range} AND ({asn_in})"
                raw_cols = ["custom_fields['asn'] AS asn_str"]
                gate_key = "custom_fields['asn']"
            if asn_in == "0 = 1":
                continue

            def _arm_gate(metric_set: set[str], gate_prefix: str) -> tuple[bool, str]:
                sub = [a for a in subset if a in metric_set]
                if not sub:
                    return False, ""
                if not is_multi or len(sub) == len(subset):
                    return True, ""
                if is_v2:
                    expr = _uint_candidate_in_clause(
                        gate_key, sub, gate_prefix, out_params, ch_type="UInt32", max_val=0xFFFFFFFF
                    )
                else:
                    expr = _candidate_in_clause(gate_key, sub, gate_prefix, out_params)
                return (expr != "0 = 1"), (expr if expr != "0 = 1" else "")

            need_p, p_gate = _arm_gate(ploss_s, f"{prefix}_ploss")
            need_j, j_gate = _arm_gate(jitter_s, f"{prefix}_jitter")
            need_r, r_gate = _arm_gate(retrans_s, f"{prefix}_retrans")
            if is_v2:
                if need_p:
                    raw_cols.append(f"if({p_gate}, `_cf_ploss`, NULL) AS ploss" if p_gate else "`_cf_ploss` AS ploss")
                if need_j:
                    raw_cols.append(
                        f"if({j_gate}, `_cf_rtt_var`, NULL) AS rtt_var" if j_gate else "`_cf_rtt_var` AS rtt_var"
                    )
                if need_r:
                    raw_cols.append(
                        f"if({r_gate}, `_cf_retrans`, NULL) AS retrans" if r_gate else "`_cf_retrans` AS retrans"
                    )
            else:
                if need_p:
                    cond = f"({p_gate}) AND custom_fields['ploss'] != ''" if p_gate else "custom_fields['ploss'] != ''"
                    raw_cols.append(f"if({cond}, {COLUMNS['ploss']}, NULL) AS ploss")
                if need_j:
                    cond = (
                        f"({j_gate}) AND custom_fields['rtt_var'] != ''" if j_gate else "custom_fields['rtt_var'] != ''"
                    )
                    raw_cols.append(f"if({cond}, {COLUMNS['rtt_var']}, NULL) AS rtt_var")
                if need_r:
                    cond = (
                        f"({r_gate}) AND custom_fields['retrans'] != ''" if r_gate else "custom_fields['retrans'] != ''"
                    )
                    raw_cols.append(f"if({cond}, {COLUMNS['retrans']}, NULL) AS retrans")
            head = ["toUInt8(0) AS d", "asn_str", f"{zero_metro} AS metro"] if combined else ["asn_str"]
            tail = (
                ["toUInt64(0) AS amp_b_le", "toUInt64(0) AS mdd_b_ge", f"count(){b_scale} AS {total_alias}"]
                if combined
                else [f"count(){b_scale} AS {total_alias}"]
            )
            sel = [
                *head,
                "CAST(avg(ploss) AS Nullable(Float64)) AS b_ploss"
                if need_p
                else "CAST(NULL AS Nullable(Float64)) AS b_ploss",
                "CAST(quantileIf(0.95)(rtt_var, rtt_var IS NOT NULL) AS Nullable(Float64)) AS b_jitter"
                if need_j
                else "CAST(NULL AS Nullable(Float64)) AS b_jitter",
                "CAST(avg(retrans) AS Nullable(Float64)) AS b_retrans"
                if need_r
                else "CAST(NULL AS Nullable(Float64)) AS b_retrans",
                *tail,
            ]
            arms.append(
                f"SELECT {', '.join(sel)} "
                f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {nah_pre}{where_sql}) "
                f"GROUP BY asn_str HAVING {total_alias} >= 100"
            )
        return arms

    def _build_amp_arm(info: dict[str, Any], *, combined: bool) -> str:
        t_kind, t_ref = info["thresh_info"]
        total_alias = "b_total" if combined else "amp_b_total"
        if is_v2:
            if info["single_pair"] is not None:
                amp_pre = f"{base_range} AND {info['pred']} AND isNotNull(`_cf_tcp_rtt`) AND `_cf_tcp_rtt` > 0"
            else:
                amp_pre = f"{base_range} AND isNotNull(`_cf_tcp_rtt`) AND `_cf_tcp_rtt` > 0 AND {info['pred']}"
            amp_where = where_base
            raw_cols = [
                "assumeNotNull(`_cf_asn`) AS asn_str",
                "assumeNotNull(`_cf_metro`) AS metro",
                "assumeNotNull(`_cf_tcp_rtt`) AS tcp_rtt",
            ]
            if t_kind == "scalar_int":
                amp_cond = f"tcp_rtt <= {t_ref}"
            elif t_kind == "prewhere_int":
                raw_cols.append("_amp_t")
                amp_cond = "tcp_rtt < _amp_t"
            elif t_kind == "prewhere_float":
                raw_cols.append("_amp_t")
                amp_cond = f"toFloat64(tcp_rtt) <= {t_ref}"
            else:
                amp_cond = f"toFloat64(tcp_rtt) <= {t_ref}"
        else:
            amp_pre = f"{base_range} AND {info['pred']}"
            amp_where = [*where_base, "custom_fields['tcp_rtt'] != ''", f"{COLUMNS['tcp_rtt']} > 0"]
            raw_cols = [
                "custom_fields['asn'] AS asn_str",
                "custom_fields['metro'] AS metro",
                f"{COLUMNS['tcp_rtt']} AS tcp_rtt",
            ]
            if t_kind == "prewhere_float":
                raw_cols.append("_amp_t")
            amp_cond = f"ifNull(tcp_rtt <= {t_ref}, 0)"
        amp_where_sql = f" WHERE {' AND '.join(amp_where)}" if amp_where else ""
        if combined:
            sel_sql = (
                "toUInt8(1) AS d, asn_str, metro, "
                "CAST(NULL AS Nullable(Float64)) AS b_ploss, "
                "CAST(NULL AS Nullable(Float64)) AS b_jitter, "
                "CAST(NULL AS Nullable(Float64)) AS b_retrans, "
                f"countIf({amp_cond}) AS amp_b_le, toUInt64(0) AS mdd_b_ge, count(){b_scale} AS {total_alias}"
            )
        else:
            sel_sql = f"asn_str, metro, countIf({amp_cond}) AS amp_b_le, count(){b_scale} AS {total_alias}"
        return (
            f"SELECT {sel_sql} "
            f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {amp_pre}{amp_where_sql}) "
            f"GROUP BY asn_str, metro HAVING {total_alias} >= 50"
        )

    def _build_mdd_arm(info: dict[str, Any], *, combined: bool) -> str:
        t_kind, t_ref = info["thresh_info"]
        mdd_id_type = info["id_type"]
        total_alias = "b_total" if combined else "mdd_b_total"
        zero_asn = "toUInt32(0)" if is_v2 else "''"
        if is_v2:
            if t_kind in ("scalar_int", "scalar"):
                mdd_pre = (
                    f"{base_range} AND {info['pred']} AND isNotNull(`_cf_delivery_rate`) AND `_cf_delivery_rate` > 0"
                )
            else:
                mdd_pre = (
                    f"{base_range} AND isNotNull(`_cf_delivery_rate`) AND `_cf_delivery_rate` > 0 AND {info['pred']}"
                )
            mdd_where = where_base
            raw_cols = [
                "assumeNotNull(`_cf_metro`) AS metro",
                "assumeNotNull(`_cf_delivery_rate`) AS delivery_rate",
            ]
            if t_kind == "scalar_int":
                mdd_cond = f"delivery_rate >= {t_ref}"
            elif t_kind == "prewhere_int":
                raw_cols.append("_mdd_t")
                mdd_cond = "delivery_rate >= _mdd_t"
            elif t_kind == "prewhere_float":
                raw_cols.append("_mdd_t")
                mdd_cond = f"toFloat64(delivery_rate) >= {t_ref}"
            else:
                mdd_cond = f"toFloat64(delivery_rate) >= {t_ref}"
            metro_out_col = "metro"
        elif mdd_id_type:
            mdd_pre = f"{base_range} AND {info['pred']}"
            if t_kind == "v1_id_int":
                raw_cols = [
                    "_mdd_raw_id AS mdd_m",
                    "toUInt64OrZero(custom_fields['delivery_rate']) AS delivery_rate",
                ]
                mdd_where = [*where_base, "custom_fields['delivery_rate'] != ''", "delivery_rate > 0"]
                mdd_cond = "delivery_rate >= _mdd_vals[mdd_m]"
            else:
                raw_cols = ["_mdd_raw_id AS mdd_m", f"{COLUMNS['delivery_rate']} AS delivery_rate"]
                mdd_where = [*where_base, "custom_fields['delivery_rate'] != ''", "delivery_rate > 0"]
                mdd_cond = "ifNull(delivery_rate >= _mdd_vals[mdd_m], 0)"
            metro_out_col = "_mdd_keys[mdd_m] AS metro"
        else:
            mdd_pre = f"{base_range} AND {info['pred']}"
            if t_kind == "scalar_int":
                raw_cols = [
                    "custom_fields['metro'] AS metro",
                    "toUInt64OrZero(custom_fields['delivery_rate']) AS delivery_rate",
                ]
                mdd_where = [*where_base, "custom_fields['delivery_rate'] != ''", "delivery_rate > 0"]
                mdd_cond = f"delivery_rate >= {t_ref}"
            else:
                raw_cols = ["custom_fields['metro'] AS metro", f"{COLUMNS['delivery_rate']} AS delivery_rate"]
                mdd_where = [*where_base, "custom_fields['delivery_rate'] != ''", f"{COLUMNS['delivery_rate']} > 0"]
                mdd_cond = f"ifNull(delivery_rate >= {t_ref}, 0)"
            metro_out_col = "metro"
        mdd_group = "mdd_m" if mdd_id_type else "metro"
        mdd_where_sql = f" WHERE {' AND '.join(mdd_where)}" if mdd_where else ""
        if combined:
            sel_sql = (
                f"toUInt8(2) AS d, {zero_asn} AS asn_str, {metro_out_col}, "
                "CAST(NULL AS Nullable(Float64)) AS b_ploss, "
                "CAST(NULL AS Nullable(Float64)) AS b_jitter, "
                "CAST(NULL AS Nullable(Float64)) AS b_retrans, "
                f"toUInt64(0) AS amp_b_le, countIf({mdd_cond}) AS mdd_b_ge, count(){b_scale} AS {total_alias}"
            )
        else:
            sel_sql = f"{metro_out_col}, countIf({mdd_cond}) AS mdd_b_ge, count(){b_scale} AS {total_alias}"
        return (
            f"SELECT {sel_sql} "
            f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {mdd_pre}{mdd_where_sql}) "
            f"GROUP BY {mdd_group} HAVING {total_alias} >= 50"
        )

    if len(enabled) == 1:
        det_id, info = next(iter(enabled.items()))
        if det_id == "network_asn_health":
            nah_params: dict[str, Any] = {}
            nah_arms = _build_nah_arms(info, nah_params, combined=False)
            if nah_arms:
                specs[det_id] = (
                    f"/* insight:batch_network_asn_nah_baseline */ {' UNION ALL '.join(nah_arms)}",
                    nah_params,
                )
        elif det_id == "asn_metro_performance":
            specs[det_id] = (
                f"/* insight:batch_network_asn_amp_baseline */ {_build_amp_arm(info, combined=False)}",
                info["params"],
            )
        else:
            mdd_with = [d for d in with_defs if d.endswith(("AS _mdd_keys", "AS _mdd_vals"))]
            single_with = f"WITH {', '.join(mdd_with)} " if (not is_v2 and info["id_type"] and mdd_with) else ""
            specs[det_id] = (
                f"/* insight:batch_network_asn_mdd_baseline */ {single_with}{_build_mdd_arm(info, combined=False)}",
                info["params"],
            )
        return specs, overflow

    combined_params: dict[str, Any] = {}
    branch_sqls: list[str] = []
    if "network_asn_health" in enabled:
        branch_sqls.extend(_build_nah_arms(enabled["network_asn_health"], combined_params, combined=True))
    if "asn_metro_performance" in enabled:
        combined_params.update(enabled["asn_metro_performance"]["params"])
        branch_sqls.append(_build_amp_arm(enabled["asn_metro_performance"], combined=True))
    if "metro_delivery_degradation" in enabled:
        combined_params.update(enabled["metro_delivery_degradation"]["params"])
        branch_sqls.append(_build_mdd_arm(enabled["metro_delivery_degradation"], combined=True))
    if not branch_sqls:
        return specs, overflow
    # Keep batch_fence inline in every arm so client.py's _PUB_FENCE_RE rewrites each arm cleanly.
    with_sql = f"WITH {', '.join(with_defs)} " if with_defs else ""
    sql = f"/* insight:batch_network_asn_baseline */ {with_sql}{' UNION ALL '.join(branch_sqls)}"
    specs["combined"] = (sql, combined_params)
    return specs, overflow


def _network_asn_finalists(
    base_by_detector: dict[str, list[dict[str, Any]]],
) -> tuple[list[tuple[str, str]], list[str]]:
    amp_rows: list[dict[str, Any]] = []
    mdd_rows: list[dict[str, Any]] = []
    if "combined" in base_by_detector:
        for r in base_by_detector["combined"]:
            d = _int(r.get("d"))
            if d == 1:
                amp_rows.append(r)
            elif d == 2:
                mdd_rows.append(r)
    amp_rows.extend(base_by_detector.get("asn_metro_performance", []))
    mdd_rows.extend(base_by_detector.get("metro_delivery_degradation", []))
    amp_finalists: list[tuple[str, str]] = []
    for r in amp_rows:
        if "amp_b_le" not in r:
            continue
        asn, metro = str(r.get("asn_str") or ""), str(r.get("metro") or "")
        b_tot = _int(r.get("amp_b_total") if "amp_b_total" in r else r.get("b_total"))
        b_le = _int(r.get("amp_b_le"))
        if asn and metro and b_tot >= 50 and b_le * 2 >= b_tot:
            amp_finalists.append((asn, metro))
    mdd_finalists: list[str] = []
    for r in mdd_rows:
        if "mdd_b_ge" not in r:
            continue
        metro = str(r.get("metro") or "")
        b_tot = _int(r.get("mdd_b_total") if "mdd_b_total" in r else r.get("b_total"))
        b_ge = _int(r.get("mdd_b_ge"))
        if metro and b_tot >= 50 and b_ge * 2 >= b_tot:
            mdd_finalists.append(metro)
    return list(dict.fromkeys(amp_finalists)), list(dict.fromkeys(mdd_finalists))


def _build_network_asn_finalists(
    amp_finalists: list[tuple[str, str]],
    mdd_finalists: list[str],
    *,
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    if (not amp_finalists and not mdd_finalists) or baseline_hours <= 0:
        return None
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    fence_parts = [batch_fence] if batch_fence else []
    where_base = [*fence_parts, *([f"({filter_clause})"] if filter_clause else [])]
    _, b_scale, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    base_range = (
        f"PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause}"
    )
    params: dict[str, Any] = {}
    amp_pred = ""
    if amp_finalists:
        if is_v2:
            pairs: list[tuple[Any, ...]] = []
            for asn_s, metro_s in amp_finalists:
                ai, mi = _parse_int(asn_s), _parse_int(metro_s)
                if ai is not None and mi is not None and 0 <= ai <= 0xFFFFFFFF and 0 <= mi <= 0xFFFFFFFF:
                    pairs.append((ai, mi))
            if pairs:
                zip_sql = _chunked_json_zip_sql(pairs, "amp_f_p", params, ch_types=("UInt32", "UInt32"))
                amp_pred = (
                    f"{COLUMNS['country']} = 'US' AND isNotNull(`_cf_asn`) AND isNotNull(`_cf_metro`) "
                    f"AND (assumeNotNull(`_cf_asn`), assumeNotNull(`_cf_metro`)) IN {zip_sql}"
                )
        else:
            zip_sql = _chunked_json_zip_sql(amp_finalists, "amp_f_p", params, ch_types=("String", "String"))
            amp_pred = (
                f"{COLUMNS['country']} = 'US' AND custom_fields['asn'] != '' AND custom_fields['metro'] != '' "
                f"AND (custom_fields['asn'], custom_fields['metro']) IN {zip_sql}"
            )
    mdd_pred = ""
    if mdd_finalists:
        if is_v2:
            metro_in = _uint_candidate_in_clause(
                "assumeNotNull(`_cf_metro`)", mdd_finalists, "mdd_f_metro", params, ch_type="UInt32", max_val=0xFFFFFFFF
            )
            if metro_in != "0 = 1":
                mdd_pred = f"isNotNull(`_cf_metro`) AND ({metro_in})"
        else:
            metro_in = _candidate_in_clause("custom_fields['metro']", mdd_finalists, "mdd_f_metro", params)
            if metro_in != "0 = 1":
                mdd_pred = f"({metro_in})"

    if not amp_pred and not mdd_pred:
        return None
    if amp_pred and not mdd_pred:
        if is_v2:
            amp_where = [*where_base, "isNotNull(`_cf_tcp_rtt`)", "`_cf_tcp_rtt` > 0"]
            raw_cols = [
                "assumeNotNull(`_cf_asn`) AS asn_str",
                "assumeNotNull(`_cf_metro`) AS metro",
                "toFloat64(`_cf_tcp_rtt`) AS tcp_rtt",
            ]
        else:
            amp_where = [*where_base, "custom_fields['tcp_rtt'] != ''", f"{COLUMNS['tcp_rtt']} > 0"]
            raw_cols = [
                "custom_fields['asn'] AS asn_str",
                "custom_fields['metro'] AS metro",
                f"{COLUMNS['tcp_rtt']} AS tcp_rtt",
            ]
        sql = (
            "/* insight:batch_network_asn_finalists */ "
            "SELECT toUInt8(1) AS d, asn_str, metro, quantile(0.50)(tcp_rtt) / 1000.0 AS amp_b_med, "
            f"CAST(NULL AS Nullable(Float64)) AS mdd_b_med, count(){b_scale} AS b_total "
            f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {base_range} AND {amp_pred} "
            f"WHERE {' AND '.join(amp_where)}) GROUP BY asn_str, metro HAVING b_total >= 50"
        )
        return sql, params
    if mdd_pred and not amp_pred:
        if is_v2:
            mdd_where = [*where_base, "isNotNull(`_cf_delivery_rate`)", "`_cf_delivery_rate` > 0"]
            raw_cols = ["assumeNotNull(`_cf_metro`) AS metro", "toFloat64(`_cf_delivery_rate`) AS delivery_rate"]
        else:
            mdd_where = [*where_base, "custom_fields['delivery_rate'] != ''", f"{COLUMNS['delivery_rate']} > 0"]
            raw_cols = ["custom_fields['metro'] AS metro", f"{COLUMNS['delivery_rate']} AS delivery_rate"]
        sql = (
            "/* insight:batch_network_asn_finalists */ "
            "SELECT toUInt8(2) AS d, '' AS asn_str, metro, CAST(NULL AS Nullable(Float64)) AS amp_b_med, "
            f"quantile(0.50)(delivery_rate) AS mdd_b_med, count(){b_scale} AS b_total "
            f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {base_range} AND {mdd_pred} "
            f"WHERE {' AND '.join(mdd_where)}) GROUP BY metro HAVING b_total >= 50"
        )
        return sql, params

    zero_asn = "toUInt32(0)" if is_v2 else "''"
    zero_metro = "toUInt32(0)" if is_v2 else "''"
    raw_cols = [
        "ifNull(`_cf_asn`, toUInt32(0)) AS asn_raw" if is_v2 else "custom_fields['asn'] AS asn_raw",
        "ifNull(`_cf_metro`, toUInt32(0)) AS metro_raw" if is_v2 else "custom_fields['metro'] AS metro_raw",
        "if(_amp_match, toFloat64(`_cf_tcp_rtt`), NULL) AS tcp_rtt"
        if is_v2
        else f"if(_amp_match AND custom_fields['tcp_rtt'] != '', {COLUMNS['tcp_rtt']}, NULL) AS tcp_rtt",
        "toUInt8(ifNull(tcp_rtt > 0, 0)) AS is_amp",
        "if(_mdd_match, toFloat64(`_cf_delivery_rate`), NULL) AS delivery_rate"
        if is_v2
        else f"if(_mdd_match AND custom_fields['delivery_rate'] != '', {COLUMNS['delivery_rate']}, NULL) AS delivery_rate",
        "toUInt8(ifNull(delivery_rate > 0, 0)) AS is_mdd",
        f"if(is_amp, asn_raw, {zero_asn}) AS amp_asn",
        f"if(is_amp, metro_raw, {zero_metro}) AS amp_metro",
        f"if(is_mdd, metro_raw, {zero_metro}) AS mdd_m",
    ]
    where_sql = f" WHERE {' AND '.join(where_base)}" if where_base else ""
    sql = (
        "/* insight:batch_network_asn_finalists */ "
        "SELECT if(grouping(amp_asn) = 0, toUInt8(1), toUInt8(2)) AS d, "
        f"if(grouping(amp_asn) = 0, amp_asn, {zero_asn}) AS asn_str, "
        "if(grouping(amp_asn) = 0, amp_metro, mdd_m) AS metro, "
        "if(grouping(amp_asn) = 0, quantileIf(0.50)(tcp_rtt, is_amp) / 1000.0, NULL) AS amp_b_med, "
        "if(grouping(mdd_m) = 0, quantileIf(0.50)(delivery_rate, is_mdd), NULL) AS mdd_b_med, "
        f"if(grouping(amp_asn) = 0, countIf(is_amp), countIf(is_mdd)){b_scale} AS b_total "
        f"FROM (SELECT {', '.join(raw_cols)} FROM {table} {base_range} "
        f"AND ((({amp_pred}) AS _amp_match) OR (({mdd_pred}) AS _mdd_match)){where_sql}) "
        "GROUP BY GROUPING SETS ((amp_asn, amp_metro), (mdd_m)) "
        f"HAVING (grouping(amp_asn) = 0 AND amp_asn != {zero_asn} AND amp_metro != {zero_metro} AND b_total >= 50) "
        f"OR (grouping(mdd_m) = 0 AND mdd_m != {zero_metro} AND b_total >= 50)"
    )
    return sql, params


def _merge_network_asn_phase2(
    win_rows: list[dict[str, Any]],
    base_by_detector: dict[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Combine Phase 1 window aggregates and Phase 2 baseline rows into ``_extract_network_asn`` shape."""
    if "combined" in base_by_detector:
        expanded: dict[str, list[dict[str, Any]]] = {k: v for k, v in base_by_detector.items() if k != "combined"}
        code_map = {
            0: ("network_asn_health", "nah_b_total"),
            1: ("asn_metro_performance", "amp_b_total"),
            2: ("metro_delivery_degradation", "mdd_b_total"),
        }
        for r in base_by_detector["combined"]:
            entry = code_map.get(_int(r.get("d")))
            if entry is None:
                continue
            det_id, tot_key = entry
            row = dict(r)
            if tot_key not in row and "b_total" in row:
                row[tot_key] = row["b_total"]
            expanded.setdefault(det_id, []).append(row)
        base_by_detector = expanded

    out: list[dict[str, Any]] = []
    if "network_asn_health" in base_by_detector:
        b_nah = {
            str(r.get("asn_str")): r for r in base_by_detector["network_asn_health"] if r.get("asn_str") is not None
        }
        for w in win_rows:
            if w.get("kind") != "nah_asn":
                continue
            asn = str(w.get("k") or "")
            b = b_nah.get(asn)
            if not b:
                continue
            w_tot, b_tot = (
                _int(w.get("w_total")),
                _int(b.get("nah_b_total") if "nah_b_total" in b else b.get("b_total")),
            )
            if w_tot < 50 or b_tot < 100:
                continue
            w_ploss, b_ploss = _opt_float(w.get("w_ploss")), _opt_float(b.get("b_ploss"))
            w_jitter, b_jitter = _opt_float(w.get("w_jitter")), _opt_float(b.get("b_jitter"))
            w_retrans, b_retrans = _opt_float(w.get("w_retrans")), _opt_float(b.get("b_retrans"))
            ploss_hit = (w_ploss or 0.0) >= 0.02 and (w_ploss or 0.0) >= (b_ploss or 0.0) * 2 + 0.005
            jitter_hit = (
                w_jitter is not None
                and b_jitter is not None
                and w_jitter >= b_jitter * 2
                and w_jitter - b_jitter >= 20000
            )
            retrans_hit = (w_retrans or 0.0) >= (b_retrans or 0.0) * 2 + 0.5
            if ploss_hit or jitter_hit or retrans_hit:
                out.append(
                    {
                        "g_asn": 0,
                        "g_metro": 1,
                        "asn_str": asn,
                        "metro": "",
                        "w_ploss": w_ploss,
                        "b_ploss": b_ploss,
                        "w_jitter": w_jitter,
                        "b_jitter": b_jitter,
                        "w_retrans": w_retrans,
                        "b_retrans": b_retrans,
                        "nah_w_total": w_tot,
                        "nah_b_total": b_tot,
                    }
                )
    if "asn_metro_performance" in base_by_detector:
        b_amp = {
            (str(r.get("asn_str")), str(r.get("metro"))): r
            for r in base_by_detector["asn_metro_performance"]
            if r.get("asn_str") is not None and r.get("metro") is not None
        }
        for w in win_rows:
            if w.get("kind") != "amp":
                continue
            asn, metro = str(w.get("k") or ""), str(w.get("k2") or "")
            b = b_amp.get((asn, metro))
            if not b:
                continue
            w_tot, b_tot = _int(w.get("w_total")), _int(b.get("amp_b_total"))
            w_med, b_med = _opt_float(w.get("amp_w_med")), _opt_float(b.get("amp_b_med"))
            if (
                w_tot >= 20
                and b_tot >= 50
                and w_med is not None
                and b_med is not None
                and w_med >= b_med * 1.5
                and w_med - b_med >= 20
            ):
                out.append(
                    {
                        "g_asn": 0,
                        "g_metro": 0,
                        "asn_str": asn,
                        "metro": metro,
                        "amp_w_med": w_med,
                        "amp_b_med": b_med,
                        "amp_w_total": w_tot,
                        "amp_b_total": b_tot,
                    }
                )
    if "metro_delivery_degradation" in base_by_detector:
        b_mdd = {
            str(r.get("metro")): r for r in base_by_detector["metro_delivery_degradation"] if r.get("metro") is not None
        }
        for w in win_rows:
            if w.get("kind") != "mdd_metro":
                continue
            metro = str(w.get("k") or "")
            b = b_mdd.get(metro)
            if not b:
                continue
            w_tot, b_tot = _int(w.get("w_total")), _int(b.get("mdd_b_total"))
            w_med, b_med = _opt_float(w.get("mdd_w_med")), _opt_float(b.get("mdd_b_med"))
            if (
                w_tot >= 20
                and b_tot >= 50
                and w_med is not None
                and b_med is not None
                and w_med > 0
                and b_med > 0
                and w_med <= b_med * 0.5
            ):
                out.append(
                    {
                        "g_asn": 1,
                        "g_metro": 0,
                        "asn_str": "",
                        "metro": metro,
                        "mdd_w_med": w_med,
                        "mdd_b_med": b_med,
                        "mdd_w_total": w_tot,
                        "mdd_b_total": b_tot,
                    }
                )
    return out


def _parse_network_asn_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    if not rows:
        return None
    if not any(r.get("kind") in ("nah_asn", "amp", "mdd_metro") for r in rows):
        has_asn = bool(active & {"network_asn_health", "asn_metro_performance"})
        has_metro = bool(active & {"asn_metro_performance", "metro_delivery_degradation"})
        asn_keys = [str(r["k"]) for r in rows if r.get("kind") == "asn" and r.get("k")]
        metro_keys = [str(r["k"]) for r in rows if r.get("kind") == "metro" and r.get("k")]
        can_nah = "network_asn_health" in active and bool(asn_keys)
        can_mdd = "metro_delivery_degradation" in active and bool(metro_keys)
        can_amp = "asn_metro_performance" in active and bool(asn_keys) and bool(metro_keys)
        if not (can_nah or can_mdd or can_amp):
            return None
        return {
            "asn": (None if len(asn_keys) > _CANDIDATE_LIMIT else asn_keys) if has_asn else [],
            "metro": (None if len(metro_keys) > _CANDIDATE_LIMIT else metro_keys) if has_metro else [],
        }

    nah_rows = [str(r["k"]) for r in rows if r.get("kind") == "nah_asn" and r.get("k")]
    amp_rows = [(str(r["k"]), str(r["k2"])) for r in rows if r.get("kind") == "amp" and r.get("k") and r.get("k2")]
    mdd_rows = [str(r["k"]) for r in rows if r.get("kind") == "mdd_metro" and r.get("k")]
    can_nah = "network_asn_health" in active and bool(nah_rows)
    can_amp = "asn_metro_performance" in active and bool(amp_rows)
    can_mdd = "metro_delivery_degradation" in active and bool(mdd_rows)
    if not (can_nah or can_amp or can_mdd):
        return None

    nah_asn: list[str] | None = (
        (None if len(nah_rows) > _CANDIDATE_LIMIT else list(dict.fromkeys(nah_rows))) if can_nah else []
    )
    amp_asn: list[str] | None = (
        (None if len(amp_rows) > _CANDIDATE_LIMIT else list(dict.fromkeys(a for a, _ in amp_rows))) if can_amp else []
    )
    amp_metro: list[str] | None = (
        (None if len(amp_rows) > _CANDIDATE_LIMIT else list(dict.fromkeys(m for _, m in amp_rows))) if can_amp else []
    )
    mdd_metro: list[str] | None = (
        (None if len(mdd_rows) > _CANDIDATE_LIMIT else list(dict.fromkeys(mdd_rows))) if can_mdd else []
    )

    asn_parts = [c for ok, c in ((can_nah, nah_asn), (can_amp, amp_asn)) if ok]
    if not asn_parts:
        combined_asn: list[str] | None = []
    elif any(c is None for c in asn_parts):
        combined_asn = None
    else:
        merged_asn = list(dict.fromkeys(v for c in asn_parts if c for v in c))
        combined_asn = None if len(merged_asn) > _CANDIDATE_LIMIT else merged_asn

    metro_parts = [c for ok, c in ((can_amp, amp_metro), (can_mdd, mdd_metro)) if ok]
    if not metro_parts:
        combined_metro: list[str] | None = []
    elif any(c is None for c in metro_parts):
        combined_metro = None
    else:
        merged_metro = list(dict.fromkeys(v for c in metro_parts if c for v in c))
        combined_metro = None if len(merged_metro) > _CANDIDATE_LIMIT else merged_metro

    return {
        "asn": combined_asn,
        "metro": combined_metro,
        "nah_asn": nah_asn,
        "amp_asn": amp_asn,
        "amp_metro": amp_metro,
        "mdd_metro": mdd_metro,
    }


def _build_network_asn(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    proj: list[tuple[str, str]] = []
    sets: list[str] = []
    detailed_cands = candidates is not None and "nah_asn" in candidates
    effective_active = set(active)
    if detailed_cands and candidates is not None:
        if candidates.get("nah_asn") == []:
            effective_active.discard("network_asn_health")
        if candidates.get("amp_asn") == [] or candidates.get("amp_metro") == []:
            effective_active.discard("asn_metro_performance")
        if candidates.get("mdd_metro") == []:
            effective_active.discard("metro_delivery_degradation")
        has_asn = bool(effective_active & {"network_asn_health", "asn_metro_performance"})
        has_metro = bool(effective_active & {"asn_metro_performance", "metro_delivery_degradation"})
    else:
        has_asn = bool(active & {"network_asn_health", "asn_metro_performance"})
        has_metro = bool(active & {"asn_metro_performance", "metro_delivery_degradation"})
        if candidates is not None:
            if has_asn and candidates.get("asn") == []:
                has_asn = False
            if has_metro and candidates.get("metro") == []:
                has_metro = False
        if not has_asn:
            effective_active.discard("network_asn_health")
            effective_active.discard("asn_metro_performance")
        if not has_metro:
            effective_active.discard("asn_metro_performance")
            effective_active.discard("metro_delivery_degradation")

    b_stride, _, b_scale = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = max(_window_sample_stride(window_hours), max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    win_count = f"count() * {w_stride}" if w_stride > 1 else "count()"

    prewhere_preds: list[str] = []
    asn_metro_filters: list[str] = []
    asn_cands = candidates.get("asn") if candidates is not None else None
    metro_cands = candidates.get("metro") if candidates is not None else None
    nah_cands = candidates.get("nah_asn") if detailed_cands and candidates is not None else None
    amp_asn_cands = candidates.get("amp_asn") if detailed_cands and candidates is not None else None
    amp_metro_cands = candidates.get("amp_metro") if detailed_cands and candidates is not None else None
    mdd_metro_cands = candidates.get("mdd_metro") if detailed_cands and candidates is not None else None
    bounded_nah_asn = isinstance(nah_cands, list) and bool(nah_cands)
    bounded_amp_asn = isinstance(amp_asn_cands, list) and bool(amp_asn_cands)
    bounded_amp_metro = isinstance(amp_metro_cands, list) and bool(amp_metro_cands)
    bounded_mdd_metro = isinstance(mdd_metro_cands, list) and bool(mdd_metro_cands)
    use_flag_asn = (
        detailed_cands
        and has_asn
        and ("network_asn_health" not in effective_active or bounded_nah_asn)
        and ("asn_metro_performance" not in effective_active or bounded_amp_asn)
    )
    use_flag_metro = (
        detailed_cands
        and has_metro
        and ("asn_metro_performance" not in effective_active or bounded_amp_metro)
        and ("metro_delivery_degradation" not in effective_active or bounded_mdd_metro)
    )
    use_inner_raw = detailed_cands and len(effective_active) >= 2
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    asn_str = "ifNull(toString(`_cf_asn`), '')" if is_v2 else "custom_fields['asn']"
    asn_not_empty = "isNotNull(`_cf_asn`)" if is_v2 else "custom_fields['asn'] != ''"
    metro_col = _column_expr("metro", table)
    metro_not_empty = "isNotNull(`_cf_metro`)" if is_v2 else f"{metro_col} != ''"
    tcp_rtt_non_empty = "isNotNull(`_cf_tcp_rtt`)" if is_v2 else "custom_fields['tcp_rtt'] != ''"
    delivery_rate_non_empty = "isNotNull(`_cf_delivery_rate`)" if is_v2 else "custom_fields['delivery_rate'] != ''"
    ploss_col = _column_expr("ploss", table)
    rtt_var_col = _column_expr("rtt_var", table)
    retrans_col = _column_expr("retrans", table)
    tcp_rtt_col = _column_expr("tcp_rtt", table)
    delivery_rate_col = _column_expr("delivery_rate", table)

    def _win_asns_sql() -> str:
        asn_win_from = _window_from(
            filter_clause=filter_clause,
            prewhere_clause=asn_not_empty,
            sample_stride=w_stride,
            window_start=window_start,
            window_end=window_end,
            table=table,
        )
        return f"SELECT {asn_str} {asn_win_from} GROUP BY {asn_str} HAVING {win_count} >= 20"

    def _win_metros_sql() -> str:
        metro_win_from = _window_from(
            filter_clause=filter_clause,
            prewhere_clause=metro_not_empty,
            sample_stride=w_stride,
            window_start=window_start,
            window_end=window_end,
            table=table,
        )
        return f"SELECT {metro_col} {metro_win_from} GROUP BY {metro_col} HAVING {win_count} >= 20"

    if use_inner_raw:
        has_nah = "network_asn_health" in effective_active
        has_amp = "asn_metro_performance" in effective_active
        has_mdd = "metro_delivery_degradation" in effective_active
        empty_str = "''" if is_v2 else "toLowCardinality('')"
        raw_proj: list[tuple[str, str]] = []
        base_proj: list[tuple[str, str]] = []
        if has_asn:
            raw_proj.append(("_asn", asn_str))
            if use_flag_asn:
                base_proj.append(("_asn_eff", "_asn"))
            else:
                base_proj.append(("_asn_eff", f"if(_asn != '' AND _asn IN ({_win_asns_sql()}), _asn, '')"))
        if has_metro:
            raw_proj.append(("_metro", metro_col))
            if use_flag_metro:
                base_proj.append(("_metro_eff", "_metro"))
            else:
                base_proj.append(("_metro_eff", f"if(_metro != '' AND _metro IN ({_win_metros_sql()}), _metro, '')"))
        if has_nah:
            nah_in_sql = (
                _candidate_in_clause(asn_str, nah_cands, "cand_nah_asn", candidate_params)
                if nah_cands
                else asn_not_empty
            )
            if is_v2:
                raw_proj.extend(
                    [
                        ("is_nah", f"({nah_in_sql})"),
                        ("_ploss", ploss_col),
                        ("_rtt_var", rtt_var_col),
                        ("_retrans", retrans_col),
                    ]
                )
                base_proj.extend(
                    [
                        ("is_nah", "is_nah"),
                        ("ploss", "if(is_nah, _ploss, NULL)"),
                        ("rtt_var", "if(is_nah, _rtt_var, NULL)"),
                        ("retrans", "if(is_nah, _retrans, NULL)"),
                    ]
                )
            else:
                raw_proj.extend(
                    [
                        ("is_nah", f"({nah_in_sql})"),
                        ("_ploss", "custom_fields['ploss']"),
                        ("_rtt_var", "custom_fields['rtt_var']"),
                        ("_retrans", "custom_fields['retrans']"),
                    ]
                )
                base_proj.extend(
                    [
                        ("is_nah", "is_nah"),
                        ("ploss", "if(is_nah AND _ploss != '', toFloat64OrNull(_ploss), NULL)"),
                        ("rtt_var", "if(is_nah AND _rtt_var != '', toFloat64OrNull(_rtt_var), NULL)"),
                        ("retrans", "if(is_nah AND _retrans != '', toFloat64OrNull(_retrans), NULL)"),
                    ]
                )
            prewhere_preds.append(f"({nah_in_sql})")
        if has_amp:
            amp_parts = [f"{COLUMNS['country']} = 'US'"]
            amp_parts.append(
                _candidate_in_clause(asn_str, amp_asn_cands, "cand_amp_asn", candidate_params)
                if amp_asn_cands
                else asn_not_empty
            )
            amp_parts.append(
                _candidate_in_clause(metro_col, amp_metro_cands, "cand_amp_metro", candidate_params)
                if amp_metro_cands
                else metro_not_empty
            )
            amp_parts.append(tcp_rtt_non_empty)
            amp_in_sql = " AND ".join(amp_parts)
            raw_proj.extend(
                [
                    ("is_amp", f"({amp_in_sql})"),
                    ("_tcp_rtt", tcp_rtt_col if is_v2 else "custom_fields['tcp_rtt']"),
                ]
            )
            base_proj.extend(
                [
                    ("is_amp", "is_amp"),
                    (
                        "tcp_rtt",
                        "if(is_amp, ifNull(_tcp_rtt, 0.0), 0.0)"
                        if is_v2
                        else "if(is_amp, toFloat64OrZero(_tcp_rtt), 0.0)",
                    ),
                ]
            )
            prewhere_preds.append(f"({amp_in_sql})")
        if has_mdd:
            mdd_metro_sql = (
                _candidate_in_clause(metro_col, mdd_metro_cands, "cand_mdd_metro", candidate_params)
                if mdd_metro_cands
                else metro_not_empty
            )
            mdd_in_sql = f"{mdd_metro_sql} AND {delivery_rate_non_empty}"
            raw_proj.extend(
                [
                    ("is_mdd", f"({mdd_in_sql})"),
                    ("_delivery_rate", delivery_rate_col if is_v2 else "custom_fields['delivery_rate']"),
                ]
            )
            base_proj.extend(
                [
                    ("is_mdd", "is_mdd"),
                    (
                        "delivery_rate",
                        "if(is_mdd, ifNull(_delivery_rate, 0.0), 0.0)"
                        if is_v2
                        else "if(is_mdd, toFloat64OrZero(_delivery_rate), 0.0)",
                    ),
                ]
            )
            prewhere_preds.append(f"({mdd_in_sql})")
        base_proj.extend([("is_b", "is_b"), ("is_w", "is_w")])
        raw_cte, source = _base_cte(
            "network_asn",
            raw_proj,
            row_filter="",
            prewhere_clause=" OR ".join(prewhere_preds),
            filter_clause=filter_clause,
            baseline_sample_stride=b_stride,
            window_sample_stride=w_stride,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            cte_name="raw",
            table=table,
            baseline_sample_plan=baseline_sample_plan,
        )
        base_select = ", ".join(alias if expr == alias else f"{expr} AS {alias}" for alias, expr in base_proj)

        dim_entries: list[tuple[int, str]] = []
        if has_nah:
            nah_cond = "is_nah" if use_flag_asn else "is_nah AND _asn_eff != ''"
            dim_entries.append((0, nah_cond))
        if has_amp:
            amp_cond = "is_amp AND tcp_rtt > 0"
            if not use_flag_asn:
                amp_cond += " AND _asn_eff != ''"
            if not use_flag_metro:
                amp_cond += " AND _metro_eff != ''"
            dim_entries.append((1, amp_cond))
        if has_mdd:
            mdd_cond = "is_mdd AND delivery_rate > 0"
            if not use_flag_metro:
                mdd_cond += " AND _metro_eff != ''"
            dim_entries.append((2, mdd_cond))
        dim_array = f"[{', '.join(f'toUInt8({d})' for d, _ in dim_entries)}]"
        if len(dim_entries) == 3:
            dim_where = f"multiIf(dim = 0, {dim_entries[0][1]}, dim = 1, {dim_entries[1][1]}, {dim_entries[2][1]})"
        else:
            dim_where = f"if(dim = {dim_entries[0][0]}, {dim_entries[0][1]}, {dim_entries[1][1]})"

        if has_nah and has_amp and has_mdd:
            asn_dim_expr = f"if(dim IN (0, 1), _asn_eff, {empty_str}) AS asn_str"
        elif has_nah and has_amp:
            asn_dim_expr = "_asn_eff AS asn_str"
        elif has_nah:
            asn_dim_expr = f"if(dim = 0, _asn_eff, {empty_str}) AS asn_str"
        else:
            asn_dim_expr = f"if(dim = 1, _asn_eff, {empty_str}) AS asn_str"

        if has_nah and has_amp and has_mdd:
            metro_dim_expr = f"if(dim IN (1, 2), _metro_eff, {empty_str}) AS metro"
        elif has_amp and has_mdd:
            metro_dim_expr = "_metro_eff AS metro"
        elif has_amp:
            metro_dim_expr = f"if(dim = 1, _metro_eff, {empty_str}) AS metro"
        else:
            metro_dim_expr = f"if(dim = 2, _metro_eff, {empty_str}) AS metro"

        exp_cols = ["dim", asn_dim_expr, metro_dim_expr]
        if has_nah:
            exp_cols.extend(["ploss", "rtt_var", "retrans"])
        if has_amp and has_mdd:
            exp_cols.append("multiIf(dim = 1, tcp_rtt, dim = 2, delivery_rate, 0.0) AS p50_val")
        elif has_amp:
            exp_cols.append("tcp_rtt AS p50_val")
        else:
            exp_cols.append("delivery_rate AS p50_val")
        exp_cols.extend(["is_b", "is_w"])

        inner_sel = ["dim", "asn_str", "metro"]
        outer_sel = [
            f"{'if(dim = 2, toUInt8(1), toUInt8(0))' if (has_mdd and (has_nah or has_amp)) else 'toUInt8(0)'} AS g_asn",
            f"{'if(dim = 0, toUInt8(1), toUInt8(0))' if (has_nah and (has_amp or has_mdd)) else 'toUInt8(0)'} AS g_metro",
            "asn_str",
            "metro",
        ]
        outer_where: list[str] = []
        if has_nah:
            inner_sel.extend(
                [
                    "avgIf(ploss, dim = 0 AND is_w) AS w_ploss",
                    "avgIf(ploss, dim = 0 AND is_b) AS b_ploss",
                    "quantileIf(0.95)(rtt_var, dim = 0 AND is_w) AS w_jitter",
                    "quantileIf(0.95)(rtt_var, dim = 0 AND is_b) AS b_jitter",
                    "avgIf(retrans, dim = 0 AND is_w) AS w_retrans",
                    "avgIf(retrans, dim = 0 AND is_b) AS b_retrans",
                ]
            )
            outer_sel.extend(
                [
                    "w_ploss",
                    "b_ploss",
                    "w_jitter",
                    "b_jitter",
                    "w_retrans",
                    "b_retrans",
                    "_w_total AS nah_w_total",
                    "_b_total AS nah_b_total",
                ]
            )
            nah_guard = ""
            if isinstance(nah_cands, list) and nah_cands and (asn_cands is None or set(nah_cands) != set(asn_cands)):
                nah_guard = f" AND {_candidate_in_clause('asn_str', nah_cands, 'cand_nah_asn', candidate_params)}"
            outer_where.append(
                "(dim = 0 AND toInt64OrNull(asn_str) IS NOT NULL AND _w_total >= 50 AND _b_total >= 100 "
                "AND ((coalesce(w_ploss, 0) >= 0.02 AND coalesce(w_ploss, 0) >= coalesce(b_ploss, 0) * 2 + 0.005) "
                "OR (w_jitter >= b_jitter * 2 AND w_jitter - b_jitter >= 20000) "
                f"OR (coalesce(w_retrans, 0) >= coalesce(b_retrans, 0) * 2 + 0.5)){nah_guard})"
            )
        if has_amp or has_mdd:
            p50_w_cond = "dim > 0 AND is_w" if has_nah else "is_w"
            p50_b_cond = "dim > 0 AND is_b" if has_nah else "is_b"
            inner_sel.extend(
                [
                    f"quantileIf(0.50)(p50_val, {p50_w_cond}) AS _p50_w",
                    f"quantileIf(0.50)(p50_val, {p50_b_cond}) AS _p50_b",
                ]
            )
        inner_sel.extend([f"countIf(is_w){w_scale} AS _w_total", f"countIf(is_b){b_scale} AS _b_total"])
        if has_amp:
            outer_sel.extend(
                [
                    "_p50_w / 1000.0 AS amp_w_med",
                    "_p50_b / 1000.0 AS amp_b_med",
                    "_w_total AS amp_w_total",
                    "_b_total AS amp_b_total",
                ]
            )
            amp_guards = ""
            if (
                isinstance(amp_asn_cands, list)
                and amp_asn_cands
                and (asn_cands is None or set(amp_asn_cands) != set(asn_cands))
            ):
                amp_guards += f" AND {_candidate_in_clause('asn_str', amp_asn_cands, 'cand_amp_asn', candidate_params)}"
            if (
                isinstance(amp_metro_cands, list)
                and amp_metro_cands
                and (metro_cands is None or set(amp_metro_cands) != set(metro_cands))
            ):
                amp_guards += (
                    f" AND {_candidate_in_clause('metro', amp_metro_cands, 'cand_amp_metro', candidate_params)}"
                )
            outer_where.append(
                "(dim = 1 AND toInt64OrNull(asn_str) IS NOT NULL AND metro != '' "
                "AND _w_total >= 20 AND _b_total >= 50 "
                f"AND (_p50_w / 1000.0) >= (_p50_b / 1000.0) * 1.5 AND (_p50_w / 1000.0) - (_p50_b / 1000.0) >= 20{amp_guards})"
            )
        if has_mdd:
            outer_sel.extend(
                [
                    "_p50_w AS mdd_w_med",
                    "_p50_b AS mdd_b_med",
                    "_w_total AS mdd_w_total",
                    "_b_total AS mdd_b_total",
                ]
            )
            mdd_guard = ""
            if (
                isinstance(mdd_metro_cands, list)
                and mdd_metro_cands
                and (metro_cands is None or set(mdd_metro_cands) != set(metro_cands))
            ):
                mdd_guard = f" AND {_candidate_in_clause('metro', mdd_metro_cands, 'cand_mdd_metro', candidate_params)}"
            outer_where.append(
                "(dim = 2 AND metro != '' AND _w_total >= 20 AND _b_total >= 50 "
                f"AND _p50_w > 0 AND _p50_b > 0 AND _p50_w <= _p50_b * 0.5{mdd_guard})"
            )

        sql = (
            f"{raw_cte}, base AS (SELECT {base_select} FROM raw), "
            f"expanded AS (SELECT {', '.join(exp_cols)} FROM base ARRAY JOIN {dim_array} AS dim WHERE {dim_where}) "
            f"SELECT {', '.join(outer_sel)} FROM ("
            f"SELECT {', '.join(inner_sel)} FROM expanded GROUP BY dim, asn_str, metro"
            f") WHERE {' OR '.join(outer_where)}"
        )
        return sql, source
    else:
        if has_asn:
            if use_flag_asn:
                proj.append(("asn_str", asn_str))
            elif not detailed_cands and isinstance(asn_cands, list) and asn_cands:
                asn_in = _candidate_in_clause(asn_str, asn_cands, "cand_asn", candidate_params)
                prewhere_preds.append(f"({asn_in})")
                proj.append(
                    (
                        "asn_str",
                        f"if({asn_in}, {asn_str}, '')" if has_metro else asn_str,
                    )
                )
            else:
                proj.append(
                    (
                        "asn_str",
                        f"if({asn_str} != '' AND {asn_str} IN ({_win_asns_sql()}), {asn_str}, '')",
                    )
                )
                if not detailed_cands:
                    asn_metro_filters.append(asn_not_empty)
        if has_metro:
            if use_flag_metro:
                proj.append(("metro", metro_col))
            elif not detailed_cands and isinstance(metro_cands, list) and metro_cands:
                metro_in = _candidate_in_clause(metro_col, metro_cands, "cand_metro", candidate_params)
                prewhere_preds.append(f"({metro_in})")
                proj.append(
                    (
                        "metro",
                        f"if({metro_in}, {metro_col}, '')" if has_asn else metro_col,
                    )
                )
            else:
                proj.append(
                    (
                        "metro",
                        f"if({metro_col} != '' AND {metro_col} IN ({_win_metros_sql()}), {metro_col}, '')",
                    )
                )
                if not detailed_cands:
                    asn_metro_filters.append(metro_not_empty)

        if "network_asn_health" in effective_active:
            nah_in_sql = (
                _candidate_in_clause(asn_str, nah_cands, "cand_nah_asn", candidate_params)
                if (detailed_cands and nah_cands)
                else asn_not_empty
            )
            if detailed_cands:
                proj.extend(
                    [
                        (
                            "ploss",
                            ploss_col if is_v2 else f"if(custom_fields['ploss'] != '', {COLUMNS['ploss']}, NULL)",
                        ),
                        (
                            "rtt_var",
                            rtt_var_col if is_v2 else f"if(custom_fields['rtt_var'] != '', {COLUMNS['rtt_var']}, NULL)",
                        ),
                        (
                            "retrans",
                            retrans_col if is_v2 else f"if(custom_fields['retrans'] != '', {COLUMNS['retrans']}, NULL)",
                        ),
                    ]
                )
                prewhere_preds.append(f"({nah_in_sql})")
            else:
                proj.extend(
                    [
                        (
                            "ploss",
                            f"if({nah_in_sql}, {ploss_col}, NULL)"
                            if is_v2
                            else f"if(({nah_in_sql}) AND custom_fields['ploss'] != '', {COLUMNS['ploss']}, NULL)",
                        ),
                        (
                            "rtt_var",
                            f"if({nah_in_sql}, {rtt_var_col}, NULL)"
                            if is_v2
                            else f"if(({nah_in_sql}) AND custom_fields['rtt_var'] != '', {COLUMNS['rtt_var']}, NULL)",
                        ),
                        (
                            "retrans",
                            f"if({nah_in_sql}, {retrans_col}, NULL)"
                            if is_v2
                            else f"if(({nah_in_sql}) AND custom_fields['retrans'] != '', {COLUMNS['retrans']}, NULL)",
                        ),
                    ]
                )
            sets.append("(asn_str)")
        if "asn_metro_performance" in effective_active:
            amp_parts = [f"{COLUMNS['country']} = 'US'", tcp_rtt_non_empty]
            if detailed_cands:
                amp_parts.append(
                    _candidate_in_clause(asn_str, amp_asn_cands, "cand_amp_asn", candidate_params)
                    if amp_asn_cands
                    else asn_not_empty
                )
                amp_parts.append(
                    _candidate_in_clause(metro_col, amp_metro_cands, "cand_amp_metro", candidate_params)
                    if amp_metro_cands
                    else metro_not_empty
                )
            amp_in_sql = " AND ".join(amp_parts)
            proj.extend(
                [
                    (
                        "tcp_rtt",
                        tcp_rtt_col if detailed_cands else f"if({amp_in_sql}, {tcp_rtt_col}, NULL)",
                    ),
                    ("country", COLUMNS["country"]),
                ]
            )
            sets.append("(asn_str, metro)")
            if detailed_cands:
                prewhere_preds.append(f"({amp_in_sql})")
        if "metro_delivery_degradation" in effective_active:
            mdd_metro_sql = (
                _candidate_in_clause(metro_col, mdd_metro_cands, "cand_mdd_metro", candidate_params)
                if (detailed_cands and mdd_metro_cands)
                else metro_not_empty
            )
            mdd_in_sql = f"{delivery_rate_non_empty} AND {mdd_metro_sql}"
            proj.append(
                (
                    "delivery_rate",
                    delivery_rate_col if detailed_cands else f"if({mdd_in_sql}, {delivery_rate_col}, NULL)",
                )
            )
            sets.append("(metro)")
            if detailed_cands:
                prewhere_preds.append(f"({mdd_in_sql})")

        prewhere_clause = " OR ".join([*prewhere_preds, *asn_metro_filters])
        cte, source = _base_cte(
            "network_asn",
            proj,
            row_filter="",
            prewhere_clause=prewhere_clause,
            filter_clause=filter_clause,
            baseline_sample_stride=b_stride,
            window_sample_stride=w_stride,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_end,
            table=table,
            baseline_sample_plan=baseline_sample_plan,
        )
    g_asn = "grouping(asn_str)" if has_asn else "toUInt8(1)"
    g_metro = "grouping(metro)" if has_metro else "toUInt8(1)"
    sel = [
        f"{g_asn} AS g_asn",
        f"{g_metro} AS g_metro",
        "asn_str" if has_asn else "'' AS asn_str",
        "metro" if has_metro else "'' AS metro",
    ]
    having: list[str] = []
    if "network_asn_health" in effective_active:
        sel.extend(
            [
                "avgIf(ploss, is_w) AS w_ploss",
                "avgIf(ploss, is_b) AS b_ploss",
                "quantileIf(0.95)(rtt_var, is_w AND asn_str != '') AS w_jitter",
                "quantileIf(0.95)(rtt_var, is_b AND asn_str != '') AS b_jitter",
                "avgIf(retrans, is_w) AS w_retrans",
                "avgIf(retrans, is_b) AS b_retrans",
                f"countIf(is_w){w_scale} AS nah_w_total",
                f"countIf(is_b){b_scale} AS nah_b_total",
            ]
        )
        nah_guard = ""
        if (
            detailed_cands
            and isinstance(nah_cands, list)
            and nah_cands
            and (asn_cands is None or set(nah_cands) != set(asn_cands))
        ):
            nah_guard = f" AND {_candidate_in_clause('asn_str', nah_cands, 'cand_nah_asn', candidate_params)}"
        having.append(
            "(g_asn = 0 AND g_metro = 1 AND toInt64OrNull(asn_str) IS NOT NULL AND nah_w_total >= 50 AND nah_b_total >= 100 "
            f"AND ((coalesce(w_ploss, 0) >= 0.02 AND coalesce(w_ploss, 0) >= coalesce(b_ploss, 0) * 2 + 0.005) "
            "OR (w_jitter >= b_jitter * 2 AND w_jitter - b_jitter >= 20000) "
            f"OR (coalesce(w_retrans, 0) >= coalesce(b_retrans, 0) * 2 + 0.5)){nah_guard})"
        )
    if "asn_metro_performance" in effective_active:
        amp = "tcp_rtt > 0 AND country = 'US'"
        sel.extend(
            [
                f"quantileIf(0.50)(tcp_rtt, is_w AND asn_str != '' AND metro != '' AND {amp}) / 1000.0 AS amp_w_med",
                f"quantileIf(0.50)(tcp_rtt, is_b AND asn_str != '' AND metro != '' AND {amp}) / 1000.0 AS amp_b_med",
                f"countIf(is_w AND {amp}){w_scale} AS amp_w_total",
                f"countIf(is_b AND {amp}){b_scale} AS amp_b_total",
            ]
        )
        amp_guards = ""
        if (
            detailed_cands
            and isinstance(amp_asn_cands, list)
            and amp_asn_cands
            and (asn_cands is None or set(amp_asn_cands) != set(asn_cands))
        ):
            amp_guards += f" AND {_candidate_in_clause('asn_str', amp_asn_cands, 'cand_amp_asn', candidate_params)}"
        if (
            detailed_cands
            and isinstance(amp_metro_cands, list)
            and amp_metro_cands
            and (metro_cands is None or set(amp_metro_cands) != set(metro_cands))
        ):
            amp_guards += f" AND {_candidate_in_clause('metro', amp_metro_cands, 'cand_amp_metro', candidate_params)}"
        having.append(
            "(g_asn = 0 AND g_metro = 0 AND toInt64OrNull(asn_str) IS NOT NULL AND metro != '' "
            f"AND amp_w_total >= 20 AND amp_b_total >= 50 AND amp_w_med >= amp_b_med * 1.5 AND amp_w_med - amp_b_med >= 20{amp_guards})"
        )
    if "metro_delivery_degradation" in effective_active:
        sel.extend(
            [
                "quantileIf(0.5)(delivery_rate, is_w AND metro != '' AND delivery_rate > 0) AS mdd_w_med",
                "quantileIf(0.5)(delivery_rate, is_b AND metro != '' AND delivery_rate > 0) AS mdd_b_med",
                f"countIf(is_w AND delivery_rate > 0){w_scale} AS mdd_w_total",
                f"countIf(is_b AND delivery_rate > 0){b_scale} AS mdd_b_total",
            ]
        )
        mdd_guard = ""
        if (
            detailed_cands
            and isinstance(mdd_metro_cands, list)
            and mdd_metro_cands
            and (metro_cands is None or set(mdd_metro_cands) != set(metro_cands))
        ):
            mdd_guard = f" AND {_candidate_in_clause('metro', mdd_metro_cands, 'cand_mdd_metro', candidate_params)}"
        having.append(
            "(g_asn = 1 AND g_metro = 0 AND metro != '' AND mdd_w_total >= 20 AND mdd_b_total >= 50 "
            f"AND mdd_w_med > 0 AND mdd_b_med > 0 AND mdd_w_med <= mdd_b_med * 0.5{mdd_guard})"
        )

    sql = f"{cte} SELECT {', '.join(sel)} FROM base GROUP BY GROUPING SETS ({', '.join(sets)}) HAVING {' OR '.join(having)}"
    return sql, source


def _extract_network_asn(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    nah: list[
        tuple[int, float | None, float | None, float | None, float | None, float | None, float | None, int, int]
    ] = []
    amp: list[tuple[int, str, float, float, int, int]] = []
    mdd: list[tuple[str, float, float, int, int]] = []

    for r in rows:
        g_asn, g_metro = _int(r.get("g_asn")), _int(r.get("g_metro"))
        if g_asn == 0 and g_metro == 1 and "network_asn_health" in active:
            asn = _parse_int(r.get("asn_str"))
            if asn is not None:
                nah.append(
                    (
                        asn,
                        _opt_float(r.get("w_ploss")),
                        _opt_float(r.get("b_ploss")),
                        _opt_float(r.get("w_jitter")),
                        _opt_float(r.get("b_jitter")),
                        _opt_float(r.get("w_retrans")),
                        _opt_float(r.get("b_retrans")),
                        _int(r.get("nah_w_total")),
                        _int(r.get("nah_b_total")),
                    )
                )
        elif g_asn == 0 and g_metro == 0 and "asn_metro_performance" in active:
            asn = _parse_int(r.get("asn_str"))
            metro = str(r.get("metro") or "")
            if asn is not None and metro:
                amp.append(
                    (
                        asn,
                        metro,
                        _float(r.get("amp_w_med")),
                        _float(r.get("amp_b_med")),
                        _int(r.get("amp_w_total")),
                        _int(r.get("amp_b_total")),
                    )
                )
        elif g_asn == 1 and g_metro == 0 and "metro_delivery_degradation" in active:
            metro = str(r.get("metro") or "")
            if metro:
                mdd.append(
                    (
                        metro,
                        _float(r.get("mdd_w_med")),
                        _float(r.get("mdd_b_med")),
                        _int(r.get("mdd_w_total")),
                        _int(r.get("mdd_b_total")),
                    )
                )

    if "network_asn_health" in active:
        out["network_asn_health"] = sorted(nah, key=lambda x: (x[1] or 0.0, x[3] or 0.0), reverse=True)[:15]
    if "asn_metro_performance" in active:
        out["asn_metro_performance"] = sorted(amp, key=lambda x: x[2] - x[3], reverse=True)[:15]
    if "metro_delivery_degradation" in active:
        out["metro_delivery_degradation"] = sorted(mdd, key=lambda x: x[2] - x[1], reverse=True)[:15]
    return out


def _fp_col(present: set[str]) -> str:
    return "ja4" if "ja4" in present else ("ja3" if "ja3" in present else "")


def _build_fingerprint_spread_candidates(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
) -> str:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = "assumeNotNull(client_ip)" if is_v2 else _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    fp = _fp_col(present) or "ja4"
    has_fp = bool(active & {"botnet_grouping", "residential_fingerprint_dispersion"})
    has_res = has_fp and "residential_fingerprint_dispersion" in active
    has_cipher = "cipher_spread" in active
    w_stride = _window_sample_stride(window_hours)
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    stride = max(1, row_sample_stride)
    p_type_col = COLUMNS["p_type"]
    raw_asn_col = "`_cf_asn`" if is_v2 else _column_expr("asn", table)
    asn_expr = f"if({p_type_col} != 'hosting', {raw_asn_col}, NULL)"
    branches: list[str] = []
    if has_fp:
        fp_col = COLUMNS[fp]
        fp_pre = f"{fp_col} != '' AND cityHash64({fp_col}) % {stride} = 0" if stride > 1 else f"{fp_col} != ''"
        fp_win_from = _window_from(
            filter_clause=filter_clause,
            row_filter=ip_not_empty,
            prewhere_clause=fp_pre,
            sample_stride=w_stride,
            window_start=window_start,
            window_end=window_end,
            table=table,
        )
        res_aggs = (
            f", uniqCombinedIf({ip_expr}, {p_type_col} != 'hosting') AS res_w_ips"
            f", uniqCombinedIf({asn_expr}, {p_type_col} != 'hosting') AS res_w_asns"
            f", countIf({p_type_col} != 'hosting'){w_scale} AS res_w_reqs"
            if has_res
            else ""
        )
        branches.append(
            f"SELECT 'fp' AS kind, {fp_col} AS k, uniqCombined({ip_expr}) AS w_ips, count(){w_scale} AS w_reqs"
            f"{res_aggs} {fp_win_from} "
            f"GROUP BY {fp_col} HAVING w_ips >= 5 LIMIT {_FP_SPREAD_CANDIDATE_LIMIT + 1}"
        )
    if has_cipher:
        cipher_col = COLUMNS["tls_ciphers_sha"]
        cipher_pre = (
            f"{cipher_col} != '' AND cityHash64({cipher_col}) % {stride} = 0" if stride > 1 else f"{cipher_col} != ''"
        )
        cipher_win_from = _window_from(
            filter_clause=filter_clause,
            row_filter=ip_not_empty,
            prewhere_clause=cipher_pre,
            sample_stride=w_stride,
            window_start=window_start,
            window_end=window_end,
            table=table,
        )
        branches.append(
            f"SELECT 'cipher' AS kind, {cipher_col} AS k, uniqCombined({ip_expr}) AS w_ips, count(){w_scale} AS w_reqs "
            f"{cipher_win_from} "
            f"GROUP BY {cipher_col} HAVING w_ips >= 5 LIMIT {_FP_SPREAD_CANDIDATE_LIMIT + 1}"
        )
    if len(branches) == 1:
        return f"/* insight:batch_fingerprint_spread_candidates */ {branches[0]}"
    fp_col = COLUMNS[fp]
    cipher_col = COLUMNS["tls_ciphers_sha"]
    if stride > 1:
        fp_match = f"({fp_col} != '' AND cityHash64({fp_col}) % {stride} = 0)"
        cipher_match = f"({cipher_col} != '' AND cityHash64({cipher_col}) % {stride} = 0)"
        pre_clause = f"({fp_match} OR {cipher_match})"
        inner_sel = (
            f"if({fp_match}, {fp_col}, '') AS _fp, if({cipher_match}, {cipher_col}, '') AS _cipher, {ip_expr} AS _ip"
        )
    else:
        pre_clause = f"{fp_col} != '' OR {cipher_col} != ''"
        inner_sel = f"{fp_col} AS _fp, {cipher_col} AS _cipher, {ip_expr} AS _ip"
    res_inner = f", {p_type_col} AS _p_type, {asn_expr} AS _asn" if has_res else ""
    win_from = _window_from(
        filter_clause=filter_clause,
        row_filter=ip_not_empty,
        prewhere_clause=pre_clause,
        sample_stride=w_stride,
        window_start=window_start,
        window_end=window_end,
        table=table,
    )
    res_aggs_gs = (
        ", uniqCombinedIf(_ip, _fp != '' AND _p_type != 'hosting') AS res_w_ips"
        ", uniqCombinedIf(_asn, _fp != '' AND _p_type != 'hosting') AS res_w_asns"
        f", countIf(_fp != '' AND _p_type != 'hosting'){w_scale} AS res_w_reqs"
        if has_res
        else ""
    )
    res_out_gs = (
        ", if(g_fp = 0, res_w_ips, toUInt64(0)) AS res_w_ips"
        ", if(g_fp = 0, res_w_asns, toUInt64(0)) AS res_w_asns"
        ", if(g_fp = 0, res_w_reqs, toUInt64(0)) AS res_w_reqs"
        if has_res
        else ""
    )
    return (
        "/* insight:batch_fingerprint_spread_candidates */ "
        "SELECT if(g_fp = 0, 'fp', 'cipher') AS kind, "
        "if(g_fp = 0, _fp, _cipher) AS k, "
        "if(g_fp = 0, fp_w_ips, c_w_ips) AS w_ips, "
        f"if(g_fp = 0, fp_w_reqs, c_w_reqs) AS w_reqs{res_out_gs} "
        "FROM (SELECT grouping(_fp) AS g_fp, _fp, _cipher, "
        f"uniqCombinedIf(_ip, _fp != '') AS fp_w_ips, countIf(_fp != ''){w_scale} AS fp_w_reqs, "
        f"uniqCombinedIf(_ip, _cipher != '') AS c_w_ips, countIf(_cipher != ''){w_scale} AS c_w_reqs{res_aggs_gs} "
        f"FROM (SELECT {inner_sel}{res_inner} {win_from}) "
        "GROUP BY GROUPING SETS ((_fp), (_cipher)) "
        "HAVING (grouping(_fp) = 0 AND _fp != '' AND fp_w_ips >= 5) "
        "OR (grouping(_fp) = 1 AND _cipher != '' AND c_w_ips >= 5)) "
        f"LIMIT {_FP_SPREAD_CANDIDATE_LIMIT + 1} BY kind"
    )


def _parse_fingerprint_spread_candidates(
    active: set[str],
    rows: list[dict[str, Any]],
) -> dict[str, list[str] | None] | None:
    has_fp = bool(active & {"botnet_grouping", "residential_fingerprint_dispersion"})
    has_res = has_fp and "residential_fingerprint_dispersion" in active
    has_cipher = "cipher_spread" in active
    fp_keys = [str(r["k"]) for r in rows if r.get("kind") == "fp" and r.get("k")]
    cipher_keys = [str(r["k"]) for r in rows if r.get("kind") == "cipher" and r.get("k")]
    if (not has_fp or not fp_keys) and (not has_cipher or not cipher_keys):
        return None
    parsed: dict[str, list[str] | None] = {
        "fp": (None if len(fp_keys) > _FP_SPREAD_CANDIDATE_LIMIT else fp_keys) if has_fp else [],
        "cipher": (None if len(cipher_keys) > _FP_SPREAD_CANDIDATE_LIMIT else cipher_keys) if has_cipher else [],
    }
    if has_res and parsed["fp"] is not None and any("res_w_ips" in r for r in rows):
        parsed["res_fp"] = [
            str(r["k"])
            for r in rows
            if r.get("kind") == "fp"
            and r.get("k")
            and _int(r.get("res_w_ips")) >= 30
            and _int(r.get("res_w_asns")) >= 5
        ]
    return parsed


def _build_fingerprint_spread_baseline(
    active: set[str],
    win_rows: list[dict[str, Any]],
    candidates: dict[str, list[str] | None],
    *,
    present: set[str],
    filter_clause: str,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, dict[str, Any]] | None:
    if baseline_hours <= 0:
        return None
    fp = _fp_col(present) or "ja4"
    has_botnet = "botnet_grouping" in active
    has_res = "residential_fingerprint_dispersion" in active
    has_cipher = "cipher_spread" in active
    raw_fp_cands = candidates.get("fp")
    raw_cipher_cands = candidates.get("cipher")
    if raw_fp_cands is None or raw_cipher_cands is None:
        return None
    res_fp_cands = list(dict.fromkeys(candidates.get("res_fp") or [])) if has_res else []
    if has_botnet:
        fp_cands = list(dict.fromkeys(raw_fp_cands))
    elif has_res:
        fp_cands = res_fp_cands
    else:
        fp_cands = []
    cipher_cands = list(dict.fromkeys(raw_cipher_cands)) if has_cipher else []
    if not fp_cands and not cipher_cands:
        return None

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_hash_expr = (
        "coalesce(cityHash64(client_ip), cityHash64(''))" if is_v2 else f"cityHash64({_column_expr('ip', table)})"
    )
    fp_col = COLUMNS[fp]
    cipher_col = COLUMNS["tls_ciphers_sha"]
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    _, _, sample_clause = _baseline_pk_sample_clause(
        baseline_hours, baseline_start, window_start, baseline_sample_plan=baseline_sample_plan
    )
    params: dict[str, Any] = {}
    where_parts: list[str] = []
    if batch_fence:
        where_parts.append(batch_fence)
    if filter_clause:
        where_parts.append(f"({filter_clause})")
    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""

    use_both = bool(fp_cands) and bool(cipher_cands)
    res_fp_set = set(res_fp_cands)
    res_fp_ids = [idx for idx, k in enumerate(fp_cands, 1) if k in res_fp_set] if use_both and res_fp_cands else []
    use_res_cols = bool(res_fp_ids) if use_both else bool(res_fp_cands)
    p_type_col = COLUMNS["p_type"]
    raw_asn_col = "`_cf_asn`" if is_v2 else _column_expr("asn", table)

    if not use_both:
        if fp_cands:
            fp_in_clause = _candidate_in_clause(fp_col, fp_cands, "cand_fp", params)
            base_from = (
                f"FROM {table} PREWHERE {pk_scope} "
                "AND event_timestamp >= {baseline_start:DateTime64(3)} "
                f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
                f"AND ({fp_in_clause}){where_sql}"
            )
            if use_res_cols:
                if len(res_fp_cands) == 1 and len(res_fp_cands) < len(fp_cands):
                    params["cand_res_fp_0"] = res_fp_cands[0]
                    res_guard = f"{fp_col} = {{cand_res_fp_0:String}} AND {p_type_col} != 'hosting'"
                elif len(res_fp_cands) < len(fp_cands):
                    res_fp_cond = _candidate_in_clause(fp_col, res_fp_cands, "cand_res_fp", params)
                    res_guard = f"({res_fp_cond}) AND {p_type_col} != 'hosting'"
                else:
                    res_guard = f"{p_type_col} != 'hosting'"
                sql = (
                    "/* insight:batch_fingerprint_spread_baseline */ "
                    "SELECT fp_val, '' AS tls_ciphers_sha, toUInt8(0) AS g_fp, toUInt8(1) AS g_cipher, "
                    "uniqCombined(ip_h) AS b_ips, uniqCombinedIf(ip_h, _is_res) AS res_b_ips, "
                    "uniqCombinedIf(_res_asn, _is_res) AS res_b_asns "
                    f"FROM (SELECT {fp_col} AS fp_val, {ip_hash_expr} AS ip_h, "
                    f"({res_guard}) AS _is_res, if(_is_res, {raw_asn_col}, NULL) AS _res_asn {base_from}) "
                    "GROUP BY fp_val"
                )
            else:
                sql = (
                    f"/* insight:batch_fingerprint_spread_baseline */ SELECT {fp_col} AS fp_val, "
                    f"'' AS tls_ciphers_sha, toUInt8(0) AS g_fp, toUInt8(1) AS g_cipher, "
                    f"uniqCombined({ip_hash_expr}) AS b_ips "
                    f"{base_from} GROUP BY fp_val"
                )
        else:
            cipher_in_clause = _candidate_in_clause(cipher_col, cipher_cands, "cand_cipher", params)
            base_from = (
                f"FROM {table} PREWHERE {pk_scope} "
                "AND event_timestamp >= {baseline_start:DateTime64(3)} "
                f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
                f"AND ({cipher_in_clause}){where_sql}"
            )
            sql = (
                f"/* insight:batch_fingerprint_spread_baseline */ SELECT '' AS fp_val, "
                f"{cipher_col} AS tls_ciphers_sha, toUInt8(1) AS g_fp, toUInt8(0) AS g_cipher, "
                f"uniqCombined({ip_hash_expr}) AS b_ips "
                f"{base_from} GROUP BY tls_ciphers_sha"
            )
        return sql, params

    fp_id_type = _id_ch_type(len(fp_cands))
    c_id_type = _id_ch_type(len(cipher_cands))
    fp_keys_sql = _chunked_json_array_sql(fp_cands, "cand_fp", params, ch_type="String")
    c_keys_sql = _chunked_json_array_sql(cipher_cands, "cand_cipher", params, ch_type="String")
    fp_ids_sql = _chunked_json_array_sql(list(range(1, len(fp_cands) + 1)), "cand_fp_id", params, ch_type=fp_id_type)
    c_ids_sql = _chunked_json_array_sql(
        list(range(1, len(cipher_cands) + 1)), "cand_cipher_id", params, ch_type=c_id_type
    )
    cand_prewhere = (
        f"((transform({fp_col}, _fp_keys, {fp_ids_sql}, to{fp_id_type}(0)) AS fp_k) > 0) "
        f"OR ((transform({cipher_col}, _c_keys, {c_ids_sql}, to{c_id_type}(0)) AS c_k) > 0)"
    )
    base_from = (
        f"FROM {table} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{sample_clause} "
        f"AND ({cand_prewhere}){where_sql}"
    )

    if use_res_cols:
        if len(res_fp_ids) == 1 and len(res_fp_ids) < len(fp_cands):
            params["cand_res_fp_0"] = res_fp_ids[0]
            res_guard = f"fp_k = {{cand_res_fp_0:{fp_id_type}}} AND {p_type_col} != 'hosting'"
        elif len(res_fp_ids) < len(fp_cands):
            res_in = _chunked_json_array_sql(res_fp_ids, "cand_res_fp", params, ch_type=fp_id_type)
            res_guard = f"fp_k IN {res_in} AND {p_type_col} != 'hosting'"
        else:
            res_guard = f"fp_k > 0 AND {p_type_col} != 'hosting'"
    else:
        res_guard = ""

    if len(fp_cands) * len(cipher_cands) <= 64:
        if use_res_cols:
            sql = (
                f"/* insight:batch_fingerprint_spread_baseline */ WITH {fp_keys_sql} AS _fp_keys, {c_keys_sql} AS _c_keys "
                "SELECT grouping(fp_k) AS g_fp, grouping(c_k) AS g_cipher, "
                "if(grouping(fp_k) = 0, _fp_keys[fp_k], '') AS fp_val, "
                "if(grouping(c_k) = 0, _c_keys[c_k], '') AS tls_ciphers_sha, "
                "uniqCombinedMerge(ip_st) AS b_ips, "
                "if(grouping(fp_k) = 0, uniqCombinedMergeIf(ip_st, _is_res), toUInt64(0)) AS res_b_ips, "
                "if(grouping(fp_k) = 0, uniqCombinedMergeIf(asn_st, _is_res), toUInt64(0)) AS res_b_asns "
                "FROM ("
                "SELECT fp_k, c_k, _is_res, "
                "uniqCombinedState(ip_h) AS ip_st, uniqCombinedState(_res_asn) AS asn_st "
                f"FROM (SELECT fp_k, c_k, {ip_hash_expr} AS ip_h, ({res_guard}) AS _is_res, {raw_asn_col} AS _res_asn "
                f"{base_from}) GROUP BY fp_k, c_k, _is_res"
                ") GROUP BY GROUPING SETS ((fp_k), (c_k)) "
                "HAVING (grouping(fp_k) = 0 AND fp_k != 0) OR (grouping(c_k) = 0 AND c_k != 0)"
            )
        else:
            sql = (
                f"/* insight:batch_fingerprint_spread_baseline */ WITH {fp_keys_sql} AS _fp_keys, {c_keys_sql} AS _c_keys "
                "SELECT grouping(fp_k) AS g_fp, grouping(c_k) AS g_cipher, "
                "if(grouping(fp_k) = 0, _fp_keys[fp_k], '') AS fp_val, "
                "if(grouping(c_k) = 0, _c_keys[c_k], '') AS tls_ciphers_sha, "
                "uniqCombinedMerge(ip_st) AS b_ips "
                "FROM ("
                "SELECT fp_k, c_k, uniqCombinedState(ip_h) AS ip_st "
                f"FROM (SELECT fp_k, c_k, {ip_hash_expr} AS ip_h {base_from}) GROUP BY fp_k, c_k"
                ") GROUP BY GROUPING SETS ((fp_k), (c_k)) "
                "HAVING (grouping(fp_k) = 0 AND fp_k != 0) OR (grouping(c_k) = 0 AND c_k != 0)"
            )
        return sql, params

    if use_res_cols:
        res_inner_cols = f", ({res_guard}) AS _is_res, if(_is_res, {raw_asn_col}, NULL) AS _res_asn"
        res_outer_sel = (
            ", if(grouping(fp_k) = 0, uniqCombinedIf(ip_h, _is_res), toUInt64(0)) AS res_b_ips"
            ", if(grouping(fp_k) = 0, uniqCombinedIf(_res_asn, _is_res), toUInt64(0)) AS res_b_asns"
        )
    else:
        res_inner_cols = ""
        res_outer_sel = ""

    sql = (
        f"/* insight:batch_fingerprint_spread_baseline */ WITH {fp_keys_sql} AS _fp_keys, {c_keys_sql} AS _c_keys "
        "SELECT grouping(fp_k) AS g_fp, grouping(c_k) AS g_cipher, "
        "if(grouping(fp_k) = 0, _fp_keys[fp_k], '') AS fp_val, "
        "if(grouping(c_k) = 0, _c_keys[c_k], '') AS tls_ciphers_sha, "
        f"uniqCombined(ip_h) AS b_ips{res_outer_sel} "
        "FROM ("
        f"SELECT fp_k, c_k, {ip_hash_expr} AS ip_h{res_inner_cols} "
        f"{base_from}"
        ") GROUP BY GROUPING SETS ((fp_k), (c_k)) "
        "HAVING (grouping(fp_k) = 0 AND fp_k != 0) OR (grouping(c_k) = 0 AND c_k != 0)"
    )
    return sql, params


def _merge_fingerprint_spread_phase2(
    active: set[str],
    win_rows: list[dict[str, Any]],
    base_rows: list[dict[str, Any]],
    candidates: dict[str, list[str] | None],
) -> list[dict[str, Any]]:
    fp_base: dict[str, dict[str, Any]] = {}
    cipher_base: dict[str, dict[str, Any]] = {}
    for r in base_rows:
        if _int(r.get("g_fp")) == 0 and r.get("fp_val"):
            fp_base[str(r["fp_val"])] = r
        elif _int(r.get("g_cipher")) == 0 and r.get("tls_ciphers_sha"):
            cipher_base[str(r["tls_ciphers_sha"])] = r
    res_fp_set = set(candidates.get("res_fp") or [])
    merged: list[dict[str, Any]] = []
    for w in win_rows:
        kind = w.get("kind")
        key = str(w.get("k") or "")
        if not key:
            continue
        if kind == "fp" and (active & {"botnet_grouping", "residential_fingerprint_dispersion"}):
            b = fp_base.get(key)
            row: dict[str, Any] = {
                "g_fp": 0,
                "g_cipher": 1,
                "fp_val": key,
                "tls_ciphers_sha": "",
                "w_ips": _int(w.get("w_ips")),
                "w_reqs": _int(w.get("w_reqs")),
                "b_ips": _int(b.get("b_ips")) if b else 0,
            }
            if "residential_fingerprint_dispersion" in active:
                rw_ips = _int(w.get("res_w_ips"))
                rw_asns = _int(w.get("res_w_asns"))
                if key in res_fp_set and rw_ips >= 30 and rw_asns >= 5:
                    row["res_w_ips"] = rw_ips
                    row["res_w_asns"] = rw_asns
                    row["res_w_reqs"] = _int(w.get("res_w_reqs"))
                    row["res_b_ips"] = _int(b.get("res_b_ips")) if b else 0
                    row["res_b_asns"] = _int(b.get("res_b_asns")) if b else 0
            merged.append(row)
        elif kind == "cipher" and "cipher_spread" in active:
            b = cipher_base.get(key)
            merged.append(
                {
                    "g_fp": 1,
                    "g_cipher": 0,
                    "fp_val": "",
                    "tls_ciphers_sha": key,
                    "w_ips": _int(w.get("w_ips")),
                    "w_reqs": _int(w.get("w_reqs")),
                    "b_ips": _int(b.get("b_ips")) if b else 0,
                }
            )
    return merged


def _build_fingerprint_spread(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    candidates: dict[str, list[str] | None] | None = None,
    candidate_params: dict[str, Any] | None = None,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, QuerySource]:
    fp = _fp_col(present) or "ja4"
    has_fp = bool(active & {"botnet_grouping", "residential_fingerprint_dispersion"})
    has_cipher = "cipher_spread" in active
    if candidates is not None:
        if has_fp and candidates.get("fp") == []:
            has_fp = False
        if has_cipher and candidates.get("cipher") == []:
            has_cipher = False
    b_stride, _, _ = _baseline_weight_and_scale(baseline_hours, baseline_sample_plan)
    w_stride = _window_sample_stride(window_hours)
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    stride = max(1, row_sample_stride)
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    ip_not_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    use_sets = has_fp and has_cipher
    proj: list[tuple[str, str]] = [("ip_h", f"cityHash64({ip_expr})")]
    if has_fp:
        proj.append((fp, COLUMNS[fp]))
    if has_fp and "residential_fingerprint_dispersion" in active:
        proj.extend(
            [
                ("asn", f"if({COLUMNS['p_type']} != 'hosting', {_column_expr('asn', table)}, NULL)"),
                ("p_type", COLUMNS["p_type"]),
            ]
        )
    if has_cipher:
        proj.append(("cipher_key" if use_sets else "tls_ciphers_sha", COLUMNS["tls_ciphers_sha"]))

    prewhere_preds: list[str] = []
    where_preds: list[str] = []
    in_fp_expr = f"{COLUMNS[fp]} != ''"
    in_cipher_expr = f"{COLUMNS['tls_ciphers_sha']} != ''"
    if has_fp:
        fp_col = COLUMNS[fp]
        fp_cands = candidates.get("fp") if candidates is not None else None
        if isinstance(fp_cands, list) and fp_cands:
            fp_in_clause = _candidate_in_clause(fp_col, fp_cands, "cand_fp", candidate_params)
            prewhere_preds.append(f"(({fp_in_clause}) AS _in_fp)" if use_sets else f"({fp_in_clause})")
            in_fp_expr = f"({fp_col} != '' AND _in_fp)" if use_sets else f"({fp_col} != '' AND ({fp_in_clause}))"
        else:
            fp_hash_pre = f"{fp_col} != '' AND cityHash64({fp_col}) % {stride} = 0" if stride > 1 else ""
            fp_win_from = _window_from(
                filter_clause=filter_clause,
                row_filter=f"{fp_col} != '' AND {ip_not_empty}",
                prewhere_clause=fp_hash_pre,
                sample_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                table=table,
            )
            win_fps = f"SELECT {fp_col} {fp_win_from} GROUP BY {fp_col} HAVING uniqCombined({ip_expr}) >= 4"
            fp_guard = f"{fp_hash_pre} AND " if fp_hash_pre else f"{fp_col} != '' AND "
            where_preds.append(f"({fp_guard}{fp_col} IN ({win_fps}))")
            in_fp_expr = f"({fp_hash_pre})" if fp_hash_pre else f"{fp_col} != ''"
    if has_cipher:
        cipher_col = COLUMNS["tls_ciphers_sha"]
        cipher_cands = candidates.get("cipher") if candidates is not None else None
        if isinstance(cipher_cands, list) and cipher_cands:
            cipher_in_clause = _candidate_in_clause(cipher_col, cipher_cands, "cand_cipher", candidate_params)
            prewhere_preds.append(f"(({cipher_in_clause}) AS _in_cipher)" if use_sets else f"({cipher_in_clause})")
            in_cipher_expr = (
                f"({cipher_col} != '' AND _in_cipher)" if use_sets else f"({cipher_col} != '' AND ({cipher_in_clause}))"
            )
        else:
            cipher_hash_pre = f"{cipher_col} != '' AND cityHash64({cipher_col}) % {stride} = 0" if stride > 1 else ""
            cipher_win_from = _window_from(
                filter_clause=filter_clause,
                row_filter=f"{cipher_col} != '' AND {ip_not_empty}",
                prewhere_clause=cipher_hash_pre,
                sample_stride=w_stride,
                window_start=window_start,
                window_end=window_end,
                table=table,
            )
            win_ciphers = (
                f"SELECT {cipher_col} {cipher_win_from} GROUP BY {cipher_col} HAVING uniqCombined({ip_expr}) >= 4"
            )
            cipher_guard = f"{cipher_hash_pre} AND " if cipher_hash_pre else f"{cipher_col} != '' AND "
            where_preds.append(f"({cipher_guard}{cipher_col} IN ({win_ciphers}))")
            in_cipher_expr = f"({cipher_hash_pre})" if cipher_hash_pre else f"{cipher_col} != ''"
    if use_sets:
        proj.extend([("in_fp", in_fp_expr), ("in_cipher", in_cipher_expr)])
    if prewhere_preds and not where_preds:
        prewhere_clause = " OR ".join(prewhere_preds)
        row_filter = ""
    else:
        prewhere_clause = ""
        row_filter = " OR ".join([*prewhere_preds, *where_preds])

    cte, source = _base_cte(
        "fingerprint_spread",
        proj,
        row_filter=row_filter,
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        baseline_sample_stride=b_stride,
        window_sample_stride=w_stride,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        table=table,
        baseline_sample_plan=baseline_sample_plan,
        split_batch_fence=True,
    )
    if use_sets:
        sel = [
            "toUInt8(d != 0) AS g_fp",
            "toUInt8(d != 1) AS g_cipher",
            f"if(d = 0, {fp}, cipher_key) AS key",
            "if(d = 0, key, '') AS fp_val",
            "if(d = 1, key, '') AS tls_ciphers_sha",
            "uniqCombinedIf(ip_h, is_w) AS w_ips",
            f"countIf(is_w){w_scale} AS w_reqs",
            "uniqCombinedIf(ip_h, is_b) AS b_ips",
        ]
        having: list[str] = []
        if "botnet_grouping" in active:
            having.append(
                "(g_fp = 0 AND key != '' AND w_ips >= 5 "
                "AND w_ips > b_ips / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
            )
        having.append(
            "(g_cipher = 0 AND key != '' AND w_ips >= 5 "
            "AND w_ips > b_ips / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
        )
        if "residential_fingerprint_dispersion" in active:
            sel.extend(
                [
                    "uniqCombinedIf(ip_h, d = 0 AND is_w AND p_type != 'hosting') AS res_w_ips",
                    "uniqCombinedIf(asn, d = 0 AND is_w AND p_type != 'hosting') AS res_w_asns",
                    f"countIf(d = 0 AND is_w AND p_type != 'hosting'){w_scale} AS res_w_reqs",
                    "uniqCombinedIf(ip_h, d = 0 AND is_b AND p_type != 'hosting') AS res_b_ips",
                    "uniqCombinedIf(asn, d = 0 AND is_b AND p_type != 'hosting') AS res_b_asns",
                ]
            )
            having.append("(g_fp = 0 AND key != '' AND res_w_ips >= 30 AND res_w_asns >= 5)")
        sql = (
            f"{cte} SELECT {', '.join(sel)} FROM base "
            "ARRAY JOIN arrayFilter(_d -> if(_d = 0, in_fp, in_cipher), [0, 1]) AS d "
            f"GROUP BY d, key HAVING {' OR '.join(having)}"
        )
        return sql, source

    g_fp = "toUInt8(0)" if has_fp else "toUInt8(1)"
    g_cipher = "toUInt8(0)" if has_cipher else "toUInt8(1)"
    group_by = f"GROUP BY {fp}" if has_fp else "GROUP BY tls_ciphers_sha"
    sel = [
        f"{g_fp} AS g_fp",
        f"{g_cipher} AS g_cipher",
        f"{fp} AS fp_val" if has_fp else "'' AS fp_val",
        "tls_ciphers_sha" if has_cipher else "'' AS tls_ciphers_sha",
        "uniqCombinedIf(ip_h, is_w) AS w_ips",
        f"countIf(is_w){w_scale} AS w_reqs",
        "uniqCombinedIf(ip_h, is_b) AS b_ips",
    ]
    having = []
    if has_fp and "botnet_grouping" in active:
        having.append(
            f"(g_fp = 0 AND {fp} != '' AND w_ips >= 5 "
            "AND w_ips > b_ips / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
        )
    if has_cipher:
        having.append(
            "(g_cipher = 0 AND tls_ciphers_sha != '' AND w_ips >= 5 "
            "AND w_ips > b_ips / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
        )
    if has_fp and "residential_fingerprint_dispersion" in active:
        sel.extend(
            [
                "uniqCombinedIf(ip_h, is_w AND p_type != 'hosting') AS res_w_ips",
                "uniqCombinedIf(asn, is_w AND p_type != 'hosting') AS res_w_asns",
                f"countIf(is_w AND p_type != 'hosting'){w_scale} AS res_w_reqs",
                "uniqCombinedIf(ip_h, is_b AND p_type != 'hosting') AS res_b_ips",
                "uniqCombinedIf(asn, is_b AND p_type != 'hosting') AS res_b_asns",
            ]
        )
        having.append(f"(g_fp = 0 AND {fp} != '' AND res_w_ips >= 30 AND res_w_asns >= 5)")

    sql = f"{cte} SELECT {', '.join(sel)} FROM base {group_by} HAVING {' OR '.join(having)}"
    return sql, source


def _extract_fingerprint_spread(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {d: [] for d in active}
    botnet: list[tuple[str, int, int, int, float]] = []
    cipher: list[tuple[str, int, int, int, float]] = []
    res: list[tuple[str, int, int, int, int, float]] = []
    b_scale = max(baseline_hours, 1.0)

    for r in rows:
        g_fp, g_c = _int(r.get("g_fp")), _int(r.get("g_cipher"))
        w_ips, w_reqs, b_ips = _int(r.get("w_ips")), _int(r.get("w_reqs")), _int(r.get("b_ips"))
        expected = b_ips / b_scale * window_hours
        ratio = w_ips / max(expected, 1.0)
        if g_fp == 0:
            fp_val = str(r.get("fp_val") or "")
            if "botnet_grouping" in active and fp_val and w_ips >= 5 and w_ips > expected * 3:
                botnet.append((fp_val, w_ips, w_reqs, b_ips, ratio))
            if "residential_fingerprint_dispersion" in active and fp_val:
                rw_ips, rw_asns = _int(r.get("res_w_ips")), _int(r.get("res_w_asns"))
                if rw_ips >= 30 and rw_asns >= 5:
                    rw_reqs, rb_ips, rb_asns = (
                        _int(r.get("res_w_reqs")),
                        _int(r.get("res_b_ips")),
                        _int(r.get("res_b_asns")),
                    )
                    res.append((fp_val, rw_ips, rw_asns, rw_reqs, rb_ips, rw_asns / max(float(rb_asns), 1.0)))
        elif g_c == 0 and "cipher_spread" in active:
            sha = str(r.get("tls_ciphers_sha") or "")
            if sha and w_ips >= 5 and w_ips > expected * 3:
                cipher.append((sha, w_ips, w_reqs, b_ips, ratio))

    if "botnet_grouping" in active:
        out["botnet_grouping"] = sorted(botnet, key=lambda x: x[4], reverse=True)[:10]
    if "cipher_spread" in active:
        out["cipher_spread"] = [
            (s, wi, wr, bi) for s, wi, wr, bi, _ in sorted(cipher, key=lambda x: x[4], reverse=True)[:10]
        ]
    if "residential_fingerprint_dispersion" in active:
        out["residential_fingerprint_dispersion"] = sorted(res, key=lambda x: x[5], reverse=True)[:10]
    return out


def _build_beaconing(
    active: set[str],
    *,
    present: set[str],
    rollup_span: tuple[datetime, datetime] | None,
    filter_clause: str,
    row_sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    est_window_rows: float | None = None,
) -> tuple[str, QuerySource]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    ip_expr = _column_expr("ip", table)
    fp = _fp_col(present) or "ja4"
    fp_expr = COLUMNS[fp]
    sec_expr = COLUMNS["sec"]
    stride = max(1, row_sample_stride)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    probe_where_parts = ([batch_fence] if batch_fence else []) + ([f"({filter_clause})"] if filter_clause else [])
    probe_where = f" WHERE {' AND '.join(probe_where_parts)}" if probe_where_parts else ""
    bot_filter = f"NOT (ua != '' AND multiSearchAnyCaseInsensitive(ua, {_BOT_UA_NEEDLES_SQL}))"
    gaps_expr = (
        "if(n_events >= 13, arraySlice(arrayDifference(arraySort(groupUniqArray(sec))), 2), "
        "CAST([], 'Array(Int64)')) AS gaps_arr"
    )
    if is_v2:
        ip_nn = "assumeNotNull(client_ip)"
        ip_h_expr = "coalesce(cityHash64(client_ip), cityHash64(''))"
        proj: list[tuple[str, str]] = [("sec", sec_expr), ("ip_h", ip_h_expr), ("ua", COLUMNS["ua"])]
        sub_clause = ""
        if stride > 1 and window_start is not None and window_end is not None:
            sub_s = beaconing_trailing_subwindow_s(
                to_utc_epoch_s(window_end) - to_utc_epoch_s(window_start),
                stride,
                est_window_rows,
            )
            if sub_s is not None:
                sub_clause = f"event_timestamp >= toDateTime({to_utc_epoch_s(window_end) - sub_s}, 'UTC') AND "
        span_having = (
            "(toInt64(toUnixTimestamp(max(event_timestamp))) - toInt64(toUnixTimestamp(min(event_timestamp)))) >= 12"
        )
        if stride > 1:
            ip_keep = f"(isNotNull(client_ip) AND cityHash64({_v2_nonnull_ip_hash_str_sql(ip_nn)}) % {stride} = 0)"
            fp_keep = f"({fp_expr} != '' AND cityHash64({fp_expr}) % {stride} = 0)"
            cand_ip_sql = (
                "cand_ip AS ("
                f"SELECT {ip_nn} AS _ip FROM {table} "
                f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND {sub_clause}{ip_keep}{probe_where} "
                f"GROUP BY _ip HAVING count() >= 13 AND {span_having})"
            )
            cand_fp_sql = (
                "cand_fp AS ("
                f"SELECT {fp_expr} AS _fp FROM {table} "
                f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND {sub_clause}{fp_keep}{probe_where} "
                f"GROUP BY _fp HAVING count() >= 13 AND {span_having})"
            )
            proj.extend(
                [
                    ("m_ip", f"if({ip_keep} AND client_ip IN (SELECT _ip FROM cand_ip), client_ip, NULL)"),
                    ("m_fp", f"if({fp_keep} AND {fp_expr} IN (SELECT _fp FROM cand_fp), {fp_expr}, '')"),
                ]
            )
            cand_match = (
                f"(({ip_keep} AND client_ip IN (SELECT _ip FROM cand_ip)) "
                f"OR ({fp_keep} AND {fp_expr} IN (SELECT _fp FROM cand_fp)))"
            )
            prewhere_clause = f"{sub_clause}{cand_match}"
            meta_sql = (
                "meta AS ("
                "SELECT grouping(m_ip) AS g_ip, m_ip AS ip_ent, m_fp AS fp_ent, "
                "if(grouping(m_ip) = 0, uniqCombined(ua), uniqCombined(ip_h)) AS diversity, "
                "count() AS n_events, (max(sec) - min(sec)) AS span_s, "
                f"{gaps_expr} "
                "FROM base "
                f"WHERE {bot_filter} "
                "GROUP BY GROUPING SETS ((m_ip), (m_fp)) "
                "HAVING ((g_ip = 0 AND isNotNull(ip_ent)) OR (g_ip = 1 AND fp_ent != '')) "
                "AND n_events >= 13 AND span_s >= 12 AND length(gaps_arr) >= 12 "
                "AND (n_events * 1.0 / nullIf(span_s, 0)) < 2.0), "
            )
        else:
            cand_ip_sql = (
                "cand_ip AS ("
                f"SELECT {ip_nn} AS _ip FROM {table} "
                f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND isNotNull(client_ip){probe_where} "
                f"GROUP BY _ip HAVING count() >= 13 AND {span_having})"
            )
            cand_fp_sql = (
                "cand_fp AS ("
                f"SELECT {fp_expr} AS _fp FROM {table} "
                f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}} AND {fp_expr} != ''{probe_where} "
                f"GROUP BY _fp HAVING count() >= 13 AND {span_having})"
            )
            proj.extend([("ip", "client_ip"), (fp, fp_expr)])
            prewhere_clause = (
                "((isNotNull(client_ip) AND client_ip IN (SELECT _ip FROM cand_ip)) "
                f"OR ({fp_expr} != '' AND {fp_expr} IN (SELECT _fp FROM cand_fp)))"
            )
            meta_sql = (
                "meta AS ("
                f"SELECT grouping(ip) AS g_ip, ip AS ip_ent, {fp} AS fp_ent, "
                "if(grouping(ip) = 0, uniqCombined(ua), uniqCombined(ip_h)) AS diversity, "
                "count() AS n_events, (max(sec) - min(sec)) AS span_s, "
                f"{gaps_expr} "
                "FROM base "
                f"WHERE {bot_filter} "
                f"GROUP BY GROUPING SETS ((ip), ({fp})) "
                "HAVING ((g_ip = 0 AND isNotNull(ip_ent)) OR (g_ip = 1 AND fp_ent != '')) "
                "AND n_events >= 13 AND span_s >= 12 AND length(gaps_arr) >= 12 "
                "AND (n_events * 1.0 / nullIf(span_s, 0)) < 2.0), "
            )
        cte, source = _base_cte(
            "beaconing",
            proj,
            window_only=True,
            row_filter="",
            prewhere_clause=prewhere_clause,
            filter_clause=filter_clause,
            table=table,
            ctes=(cand_ip_sql, cand_fp_sql),
        )
        entity_sql = f"if(a.g_ip = 0, {_v2_nonnull_ip_format_sql('assumeNotNull(a.ip_ent)')}, a.fp_ent) AS entity"
        sql = (
            f"{cte}, {meta_sql}"
            "agg AS (SELECT g_ip, ip_ent, fp_ent, diversity, n_events, span_s, "
            "length(gaps_arr) AS n_gaps, arrayAvg(gaps_arr) AS mean_gap, "
            "arrayReduce('varSamp', gaps_arr) AS var_gap, arrayReduce('stddevSamp', gaps_arr) AS sd_gap, "
            f"{_BEACON_MODE} AS mode_gap, "
            "arrayAvg(x -> if(abs(x - mode_gap) <= 1, 1.0, 0.0), gaps_arr) AS modal_frac FROM meta) "
            f"SELECT a.g_ip, {entity_sql}, a.n_gaps, a.n_events, round(a.mean_gap, 2) AS avg_interval, "
            "round(a.sd_gap, 2) AS stddev_interval, "
            "round(sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0), 3) AS cv_corr, "
            "round(a.modal_frac, 3) AS modal_frac, a.diversity, a.span_s, a.mode_gap "
            "FROM agg a WHERE a.n_gaps >= 12 AND (a.n_events * 1.0 / nullIf(a.span_s, 0)) < 2.0 "
            "AND ((a.mean_gap >= 5 AND sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0) < 0.3 AND a.modal_frac >= 0.6) "
            "OR (a.mean_gap >= 1 AND a.mean_gap < 5 AND a.modal_frac >= 0.85)) "
            "ORDER BY a.modal_frac DESC, a.n_gaps DESC"
        )
        return sql, source
    proj = [("sec", sec_expr), ("ip", ip_expr), ("ua", COLUMNS["ua"])]
    if stride > 1:
        ip_keep = f"({ip_expr} != '' AND cityHash64({ip_expr}) % {stride} = 0)"
        fp_keep = f"({fp_expr} != '' AND cityHash64({fp_expr}) % {stride} = 0)"
        proj.extend(
            [
                ("m_ip", f"if({ip_keep} AND (toUInt8(0), {ip_expr}) IN (SELECT _g, _e FROM cand_p), {ip_expr}, '')"),
                ("m_fp", f"if({fp_keep} AND (toUInt8(1), {fp_expr}) IN (SELECT _g, _e FROM cand_p), {fp_expr}, '')"),
            ]
        )
        hash_prewhere = f"({ip_keep} OR {fp_keep})"
        sub_clause = ""
        if window_start is not None and window_end is not None:
            sub_s = beaconing_trailing_subwindow_s(
                to_utc_epoch_s(window_end) - to_utc_epoch_s(window_start),
                stride,
                est_window_rows,
            )
            if sub_s is not None:
                sub_clause = f"event_timestamp >= toDateTime({to_utc_epoch_s(window_end) - sub_s}, 'UTC') AND "
        probe_prewhere = f"{sub_clause}{hash_prewhere}"
        # Keep cand_p predicate in base PREWHERE using identical expressions so ClickHouse skips ua on <13-hit entities and reuses one Set.
        cand_match = (
            f"(({ip_keep} AND (toUInt8(0), {ip_expr}) IN (SELECT _g, _e FROM cand_p)) "
            f"OR ({fp_keep} AND (toUInt8(1), {fp_expr}) IN (SELECT _g, _e FROM cand_p)))"
        )
        prewhere_clause = f"{sub_clause}{cand_match}"
        # Phase 1 probe skips ua decompression and drops <13-row / <12s entities before groupUniqArray/uniqCombined.
        cand_sql = (
            "cand_p AS ("
            "SELECT toUInt8(grouping(_s_ip)) AS _g, if(grouping(_s_ip) = 0, _s_ip, _s_fp) AS _e "
            "FROM ("
            f"SELECT {sec_expr} AS _sec, "
            f"if({ip_keep}, {ip_expr}, '') AS _s_ip, "
            f"if({fp_keep}, {fp_expr}, '') AS _s_fp "
            f"FROM {table} "
            f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}} AND {probe_prewhere}"
            f"{probe_where}) "
            "GROUP BY GROUPING SETS ((_s_ip), (_s_fp)) "
            "HAVING _e != '' AND count() >= 13 AND (max(_sec) - min(_sec)) >= 12)"
        )
        meta_sql = (
            "meta AS ("
            "SELECT grouping(m_ip) AS g_ip, if(grouping(m_ip) = 0, m_ip, m_fp) AS entity, "
            "if(grouping(m_ip) = 0, uniqCombined(ua), uniqCombined(ip)) AS diversity, "
            "count() AS n_events, (max(sec) - min(sec)) AS span_s, "
            f"{gaps_expr} "
            "FROM base "
            f"WHERE {bot_filter} "
            "GROUP BY GROUPING SETS ((m_ip), (m_fp)) "
            "HAVING entity != '' AND n_events >= 13 AND span_s >= 12 AND length(gaps_arr) >= 12 "
            "AND (n_events * 1.0 / nullIf(span_s, 0)) < 2.0), "
        )
    else:
        proj.append((fp, fp_expr))
        prewhere_clause = (
            f"(({ip_expr} != '' AND (toUInt8(0), {ip_expr}) IN (SELECT _g, _e FROM cand_p)) "
            f"OR ({fp_expr} != '' AND (toUInt8(1), {fp_expr}) IN (SELECT _g, _e FROM cand_p)))"
        )
        cand_sql = (
            "cand_p AS ("
            "SELECT toUInt8(grouping(_ip)) AS _g, if(grouping(_ip) = 0, _ip, _fp) AS _e "
            "FROM ("
            f"SELECT {sec_expr} AS _sec, {ip_expr} AS _ip, {fp_expr} AS _fp "
            f"FROM {table} "
            f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}} AND ({ip_expr} != '' OR {fp_expr} != '')"
            f"{probe_where}) "
            "GROUP BY GROUPING SETS ((_ip), (_fp)) "
            "HAVING _e != '' AND count() >= 13 AND (max(_sec) - min(_sec)) >= 12)"
        )
        meta_sql = (
            "meta AS ("
            f"SELECT grouping(ip) AS g_ip, if(grouping(ip) = 0, ip, {fp}) AS entity, "
            "if(grouping(ip) = 0, uniqCombined(ua), uniqCombined(ip)) AS diversity, "
            "count() AS n_events, (max(sec) - min(sec)) AS span_s, "
            f"{gaps_expr} "
            "FROM base "
            f"WHERE {bot_filter} "
            f"GROUP BY GROUPING SETS ((ip), ({fp})) "
            "HAVING entity != '' AND n_events >= 13 AND span_s >= 12 AND length(gaps_arr) >= 12 "
            "AND (n_events * 1.0 / nullIf(span_s, 0)) < 2.0), "
        )
    cte, source = _base_cte(
        "beaconing",
        proj,
        window_only=True,
        row_filter="",
        prewhere_clause=prewhere_clause,
        filter_clause=filter_clause,
        table=table,
        ctes=(cand_sql,),
    )
    sql = (
        f"{cte}, {meta_sql}"
        "agg AS (SELECT g_ip, entity, diversity, n_events, span_s, "
        "length(gaps_arr) AS n_gaps, arrayAvg(gaps_arr) AS mean_gap, "
        "arrayReduce('varSamp', gaps_arr) AS var_gap, arrayReduce('stddevSamp', gaps_arr) AS sd_gap, "
        f"{_BEACON_MODE} AS mode_gap, "
        "arrayAvg(x -> if(abs(x - mode_gap) <= 1, 1.0, 0.0), gaps_arr) AS modal_frac FROM meta) "
        "SELECT a.g_ip, a.entity, a.n_gaps, a.n_events, round(a.mean_gap, 2) AS avg_interval, "
        "round(a.sd_gap, 2) AS stddev_interval, "
        "round(sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0), 3) AS cv_corr, "
        "round(a.modal_frac, 3) AS modal_frac, a.diversity, a.span_s, a.mode_gap "
        "FROM agg a WHERE a.n_gaps >= 12 AND (a.n_events * 1.0 / nullIf(a.span_s, 0)) < 2.0 "
        "AND ((a.mean_gap >= 5 AND sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0) < 0.3 AND a.modal_frac >= 0.6) "
        "OR (a.mean_gap >= 1 AND a.mean_gap < 5 AND a.modal_frac >= 0.85)) "
        "ORDER BY a.modal_frac DESC, a.n_gaps DESC"
    )
    return sql, source


def _extract_beaconing(
    rows: list[dict[str, Any]], active: set[str], *, window_hours: float, baseline_hours: float
) -> dict[str, list[tuple[Any, ...]]]:
    by_ip: list[tuple[Any, ...]] = []
    by_fp: list[tuple[Any, ...]] = []
    for r in rows:
        tup = (
            r.get("entity"),
            r.get("n_gaps"),
            r.get("n_events"),
            r.get("avg_interval"),
            r.get("stddev_interval"),
            r.get("cv_corr"),
            r.get("modal_frac"),
            r.get("diversity"),
            r.get("span_s"),
            r.get("mode_gap"),
        )
        if _int(r.get("g_ip")) == 0:
            if len(by_ip) < 15:
                by_ip.append(tup)
        else:
            if len(by_fp) < 15:
                by_fp.append(tup)
    return {"repeated_patterns": by_ip, "repeated_patterns_fp": by_fp}


@dataclass(frozen=True)
class DetectionBatch:
    name: str
    member_ids: tuple[str, ...]
    build_sql: Callable[..., tuple[str, QuerySource]]
    extract_rows: Callable[..., dict[str, list[tuple[Any, ...]]]]
    rollup_shape: str | None = None
    window_only: bool = False
    build_candidates_sql: Callable[..., str] | None = None
    parse_candidates: Callable[[set[str], list[dict[str, Any]]], dict[str, list[str] | None] | None] | None = None
    build_baseline_sql: Callable[..., tuple[str, dict[str, Any]] | None] | None = None
    min_members: int = 2


DETECTION_BATCHES: tuple[DetectionBatch, ...] = (
    DetectionBatch(
        name="misc",
        member_ids=(
            "cache_hit_cliff",
            "http3_fallback",
            "origin_error_rate",
            "proxy_surge",
            "method_drift",
            "connection_type_mix",
        ),
        build_sql=_build_misc,
        extract_rows=_extract_misc,
        rollup_shape="misc",
    ),
    DetectionBatch(
        name="geo",
        member_ids=("new_country_traffic", "city_surges", "city_error_spikes", "new_city_traffic"),
        build_sql=_build_geo,
        extract_rows=_extract_geo,
        rollup_shape="geo",
    ),
    DetectionBatch(
        name="asn",
        member_ids=("asn_concentration", "new_asn_traffic", "asn_hosting_shift"),
        build_sql=_build_asn,
        extract_rows=_extract_asn,
        rollup_shape="asn",
    ),
    DetectionBatch(
        name="url_cache",
        member_ids=("cache_collapse", "cacheability_regression"),
        build_sql=_build_url_cache,
        extract_rows=_extract_url_cache,
        rollup_shape="url_cache",
    ),
    DetectionBatch(
        name="window_url",
        member_ids=("tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"),
        build_sql=_build_window_url,
        extract_rows=_extract_window_url,
        window_only=True,
        build_candidates_sql=_build_window_url_candidates,
        parse_candidates=_parse_window_url_candidates,
    ),
    DetectionBatch(
        name="latency_dim",
        member_ids=("pop_latency_regression", "region_latency", "city_latency_regressions"),
        build_sql=_build_latency_dim,
        extract_rows=_extract_latency_dim,
    ),
    DetectionBatch(
        name="url_perf",
        member_ids=("latency_regression",),
        build_sql=_build_url_perf,
        extract_rows=_extract_url_perf,
        build_candidates_sql=_build_url_perf_candidates,
        parse_candidates=lambda _active, rows: _parse_single_key_candidates(
            "url", rows, limit=_URL_PERF_CANDIDATE_LIMIT
        ),
    ),
    DetectionBatch(
        name="ip_outlier",
        member_ids=("request_size_anomaly", "connection_abuse"),
        build_sql=_build_ip_outlier,
        extract_rows=_extract_ip_outlier,
        build_candidates_sql=_build_ip_outlier_candidates,
        parse_candidates=_parse_ip_outlier_candidates,
        min_members=1,
    ),
    DetectionBatch(
        name="ip_abuse",
        member_ids=("content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"),
        build_sql=_build_ip_abuse,
        extract_rows=_extract_ip_abuse,
        build_candidates_sql=_build_ip_abuse_candidates,
        parse_candidates=_parse_ip_abuse_candidates,
        build_baseline_sql=_build_ip_abuse_baseline,
    ),
    DetectionBatch(
        name="origin_perf",
        member_ids=("origin_latency_spike", "timeout_split"),
        build_sql=_build_origin_perf,
        extract_rows=_extract_origin_perf,
        build_candidates_sql=_build_origin_perf_candidates,
        parse_candidates=_parse_origin_perf_candidates,
    ),
    DetectionBatch(
        name="network_asn",
        member_ids=("network_asn_health", "asn_metro_performance", "metro_delivery_degradation"),
        build_sql=_build_network_asn,
        extract_rows=_extract_network_asn,
        build_candidates_sql=_build_network_asn_candidates,
        parse_candidates=_parse_network_asn_candidates,
        min_members=1,
    ),
    DetectionBatch(
        name="fingerprint_spread",
        member_ids=("botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"),
        build_sql=_build_fingerprint_spread,
        extract_rows=_extract_fingerprint_spread,
        build_candidates_sql=_build_fingerprint_spread_candidates,
        parse_candidates=_parse_fingerprint_spread_candidates,
    ),
    DetectionBatch(
        name="beaconing",
        member_ids=("repeated_patterns", "repeated_patterns_fp"),
        build_sql=_build_beaconing,
        extract_rows=_extract_beaconing,
        window_only=True,
    ),
)

BATCH_BY_DETECTION: dict[str, DetectionBatch] = {
    member_id: batch for batch in DETECTION_BATCHES for member_id in batch.member_ids
}


def plan_execution(
    eligible: list[tuple[Any, Any]], present: set[str]
) -> tuple[list[tuple[DetectionBatch, list[tuple[Any, Any]]]], list[tuple[Any, Any]]]:
    """Group ``eligible`` ``(definition, detection)`` pairs into multi-member batches + standalones.

    Batches with fewer than ``batch.min_members`` active members fall back to standalone queries. When the service
    uses ``ja3`` instead of ``ja4``, ``residential_fingerprint_dispersion`` (which is ``ja4``-only)
    is left standalone so ``batch_fingerprint_spread`` never mixes ``ja3`` and ``ja4``.
    """
    fp = _fp_col(present)
    by_batch: dict[str, list[tuple[Any, Any]]] = {}
    standalone: list[tuple[Any, Any]] = []
    for pair in eligible:
        definition = pair[0]
        batch = BATCH_BY_DETECTION.get(definition.id)
        if batch is None or (definition.id == "residential_fingerprint_dispersion" and fp != "ja4"):
            standalone.append(pair)
        else:
            by_batch.setdefault(batch.name, []).append(pair)

    batches: list[tuple[DetectionBatch, list[tuple[Any, Any]]]] = []
    for batch in DETECTION_BATCHES:
        members = by_batch.get(batch.name)
        if not members:
            continue
        if len(members) >= min(batch.min_members, len(batch.member_ids)):
            batches.append((batch, members))
        else:
            standalone.extend(members)
    return batches, standalone
