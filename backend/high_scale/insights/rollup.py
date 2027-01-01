"""Hourly per-batch rollup of request_facts that lets Insights baselines skip raw fact scans.

``request_insight_hourly_v2`` holds one row per (hour, shape, batch, publication state, key values)
with an exact request count. Each shape is the set of request fields some detections group or
filter on. Rows keep ``batch_id`` and ``publication_state`` so readers apply the same publication
fence as ``request_facts``: a rollup row is visible exactly when its source batch is.

A detection reads the rollup only for baseline hours whose per-hour row count and batch checksum
match ``request_facts`` (see :func:`covered_span`); every other hour, and the whole window, is
read raw, so results stay identical to the raw-only query.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.high_scale._common import pk_range_or_expr, v2_typed_cf_string_expr, visible_fact_clauses
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour

from .sql_queries import (
    _URL_IS_PROBE_PREWHERE,
    COLUMNS,
    UNCOVERED_WINDOW_EXACT_MAX_ROWS,
    Detection,
    _column_expr,
    _prewhere_for_table,
    _sample_weight_sql,
    build_pk_time_sample_clause,
    split_visible_fact_clauses,
)

ROLLUP_BASE_TABLE = "request_insight_hourly_v2"
ROLLUP_TABLE = "request_insight_hourly_v2_effective"
ROLLUP_REPAIR_TABLE = "request_insight_hourly_v2_repair"
ROLLUP_REPAIR_MARKER_TABLE = "request_insight_hourly_v2_repair_marker"
SETTLED_ROLLUP_TABLE = "request_insight_hourly_settled_v1"
SETTLED_ROLLUP_MARKER_TABLE = "request_insight_hourly_settled_v1_marker"

# Every rollup key column, in table order. ``url`` and ``country`` are request_facts columns;
# the rest are ``custom_fields`` keys stored as ``cf_<key>``.
ROLLUP_FIELDS: tuple[str, ...] = (
    "url",
    "country",
    "status",
    "cache",
    "transport",
    "ost",
    "p_type",
    "method",
    "c_type",
    "c_speed",
    "city",
    "region",
    "asn",
    "ua",
    "referer",
    "waf_sig",
)

ROLLUP_SHAPES: dict[str, tuple[str, ...]] = {
    "url_status": ("url", "status"),
    "url_cache": ("url", "cache"),
    "misc": ("cache", "transport", "ost", "p_type", "method", "c_type", "c_speed"),
    "geo": ("country", "city", "region", "status"),
    "asn": ("asn", "p_type"),
    "ua": ("ua",),
    "referer": ("referer",),
    "waf": ("waf_sig",),
}

# Detections whose baseline only counts requests per key, so summing hourly counts is exact.
ROLLUP_DETECTIONS: dict[str, str] = {
    "error_spikes": "url_status",
    "new_probe_urls": "url_status",
    "cache_collapse": "url_cache",
    "cacheability_regression": "url_cache",
    "cache_hit_cliff": "misc",
    "http3_fallback": "misc",
    "origin_error_rate": "misc",
    "proxy_surge": "misc",
    "method_drift": "misc",
    "connection_type_mix": "misc",
    "new_country_traffic": "geo",
    "city_surges": "geo",
    "city_error_spikes": "geo",
    "new_city_traffic": "geo",
    "asn_concentration": "asn",
    "new_asn_traffic": "asn",
    "asn_hosting_shift": "asn",
    "ua_monoculture": "ua",
    "referer_monoculture": "referer",
    "waf_signal_spikes": "waf",
}

_FACT_COLUMNS = frozenset({"url", "country"})
_CF_KEY = re.compile(r"custom_fields\['([a-z0-9_]+)'\]")
_NON_ROLLUP_SOURCES = re.compile(r"\b(custom_fields|event_timestamp|client_ip|cmcd|event_id|ingest_timestamp)\b")
# Aggregates the rollup cannot reproduce: anything that is not a plain request count. ``avgIf`` is
# allowed only over window rows, which are always read raw.
_UNSAFE_AGGREGATE = re.compile(
    r"\b(uniq\w*|quantile\w*|median\w*|avg\w*|min\w*|max\w*|any\w*|group\w*|arg\w*|stddev\w*|var\w*|top\w*)\s*\("
)
_WINDOW_AVG = re.compile(r"\bavgIf\((?:[^()]|\([^()]*\))*, is_w\)")
# A sum is a request count only when it sums the weight ``n`` or an inner request count.
_NON_WEIGHT_SUM = re.compile(r"\bsum(?:If)?\((?!n[,)]|sum)")


def rollup_column(field: str) -> str:
    return field if field in _FACT_COLUMNS else f"cf_{field}"


def _source_expr(field: str, *, table: str | None = None) -> str:
    if field == "url":
        return "url"
    if field == "country":
        return "CAST(country AS String)"
    if table == REQUEST_FACTS_V2_TABLE and (typed := v2_typed_cf_string_expr(field)) is not None:
        return typed
    return f"`_cf_{field}`"


def rollup_select_sql(where: str = "", *, table: str | None = None) -> str:
    """The SELECT feeding the Insights hourly rollup (async backfill and repair source)."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    tuples = ", ".join(
        "("
        + ", ".join([f"'{shape}'"] + [_source_expr(f, table=target) if f in fields else "''" for f in ROLLUP_FIELDS])
        + ")"
        for shape, fields in ROLLUP_SHAPES.items()
    )
    keys = ", ".join(f"k.{i + 2} AS {rollup_column(f)}" for i, f in enumerate(ROLLUP_FIELDS))
    group = ", ".join(rollup_column(f) for f in ROLLUP_FIELDS)
    where_clause = f" WHERE {where}" if where else ""
    sample_weight = (
        _sample_weight_sql(target).replace("`_cf_sample_prob`", "sample_prob")
        if is_v2
        else _sample_weight_sql(target).replace("custom_fields['sample_prob']", "sample_prob")
    )
    pub_expr = "'visible' AS publication_state" if is_v2 else "publication_state"
    return (
        f"SELECT service_id, bucket_start, k.1 AS shape, batch_id, publication_state, {keys}, "
        f"sum(sample_weight) AS request_count, count() AS row_count "
        f"FROM (SELECT service_id, toStartOfHour(event_timestamp) AS bucket_start, batch_id, {pub_expr}, "
        f"`_cf_sample_prob` AS sample_prob, {sample_weight} AS sample_weight, "
        f"[{tuples}] AS keys FROM {target}{where_clause}) "
        f"ARRAY JOIN keys AS k GROUP BY service_id, bucket_start, shape, batch_id, publication_state, {group}"
    )


ROLLUP_INSERT_COLUMNS = ", ".join(
    ["service_id", "bucket_start", "shape", "batch_id", "publication_state"]
    + [rollup_column(f) for f in ROLLUP_FIELDS]
    + ["request_count", "row_count"]
)
ROLLUP_EFFECTIVE_COLUMNS: tuple[str, ...] = (
    "service_id",
    "bucket_start",
    "shape",
    "batch_id",
    "publication_state",
    *(rollup_column(f) for f in ROLLUP_FIELDS),
    "request_count",
    "row_count",
)


def rollup_needed_columns(*expressions: str) -> tuple[str, ...]:
    """Return the subset of ``ROLLUP_EFFECTIVE_COLUMNS`` referenced by ``expressions`` plus ``request_count``."""
    combined = " ".join(expressions)
    return tuple(
        col for col in ROLLUP_EFFECTIVE_COLUMNS if col == "request_count" or re.search(rf"\b{col}\b", combined)
    )


def _scoped_repair_batch_fence(batch_fence: str) -> str:
    if not batch_fence:
        return ""
    scoped = re.sub(
        r"\bGROUP BY\b",
        "AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY",
        batch_fence,
        count=1,
    )
    if scoped == batch_fence:
        raise ValueError(f"Cannot scope repair publication fence: {batch_fence!r}")
    return scoped


def _scoped_effective_rollup_branches(
    shape: str | None,
    start_param: str,
    end_param: str,
    *,
    columns: Sequence[str] | None = None,
    extra_prewhere: str = "",
    table_extra_prewhere: str = "",
    extra_where: str = "",
    ts_type: str = "DateTime64(3)",
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    include_batch_fence: bool = True,
) -> tuple[str, str, str]:
    """Return ``(settled_sql, unsettled_sql, batch_fence)`` with PK ``PREWHERE`` pushdown."""
    if shape is not None and shape not in ROLLUP_SHAPES:
        raise ValueError(f"Unsupported rollup shape: {shape!r}")
    out_cols = tuple(dict.fromkeys(columns)) if columns is not None else ROLLUP_EFFECTIVE_COLUMNS
    if not out_cols or not set(out_cols).issubset(ROLLUP_EFFECTIVE_COLUMNS):
        raise ValueError(f"Unsupported rollup columns: {out_cols!r}")
    if ts_type not in ("DateTime64(3)", "DateTime64(6, 'UTC')"):
        raise ValueError(f"Unsupported timestamp parameter type: {ts_type!r}")
    settled_pairs = tuple((int(h), int(g)) for h, g in settled_hours) if settled_hours else ()
    if settled_pairs:
        if any(g <= 0 for _, g in settled_pairs):
            raise ValueError("Settled rollup generations must be positive")
        if "batch_id" in out_cols or "publication_state" in out_cols:
            raise ValueError("Settled rollup cannot return batch_id or publication_state")
        if unsettled_spans is None:
            raise ValueError("unsettled_spans is required when settled_hours is provided")
    elif unsettled_spans is not None and len(unsettled_spans) == 0:
        raise ValueError("At least one of settled_hours or unsettled_spans must be non-empty")
    time_range = f"bucket_start >= {{{start_param}:{ts_type}}} AND bucket_start < {{{end_param}:{ts_type}}}"
    shape_clause = f" AND shape = '{shape}'" if shape is not None else ""
    cols = ", ".join(out_cols)
    if settled_pairs:
        settled_pairs_sql = ", ".join(f"(toDateTime({h}, 'UTC'), toUInt64({g}))" for h, g in settled_pairs)
        min_h = min(h for h, _ in settled_pairs)
        max_h = max(h for h, _ in settled_pairs)
        time_range_bounds = (
            f"bucket_start >= toDateTime({min_h}, 'UTC') AND bucket_start <= toDateTime({max_h}, 'UTC') AND "
        )
        settled_shape = f"shape = '{shape}' AND " if shape is not None else ""
        settled_where_sql = f" WHERE {extra_where}" if extra_where else ""
        settled_sql = (
            f"SELECT {cols} FROM {SETTLED_ROLLUP_TABLE} AS s "
            f"PREWHERE service_id={{service_id:String}} AND {settled_shape}{time_range_bounds}"
            f"(bucket_start, generation) IN ({settled_pairs_sql}){extra_prewhere}{table_extra_prewhere}{settled_where_sql}"
        )
        if not unsettled_spans:
            return settled_sql, "", ""
        unsettled_range = f"{time_range} AND {pk_range_or_expr(list(unsettled_spans), column='bucket_start')}"
        marker_prewhere = f"service_id={{service_id:String}} AND {unsettled_range}{extra_prewhere}"
        table_prewhere = (
            f"service_id={{service_id:String}}{shape_clause} AND {unsettled_range}"
            f"{extra_prewhere}{table_extra_prewhere}"
        )
    else:
        settled_sql = ""
        marker_prewhere = f"service_id={{service_id:String}} AND {time_range}{extra_prewhere}"
        table_prewhere = (
            f"service_id={{service_id:String}}{shape_clause} AND {time_range}{extra_prewhere}{table_extra_prewhere}"
        )
    base_pk, batch_fence = split_visible_fact_clauses("request", table=ROLLUP_BASE_TABLE)
    repair_pk, _ = split_visible_fact_clauses("request", table=ROLLUP_REPAIR_TABLE)
    base_pub_scope = " AND ".join(c for c in base_pk.split(" AND ") if c and c != "service_id={service_id:String}")
    repair_pub_scope = " AND ".join(c for c in repair_pk.split(" AND ") if c and c != "service_id={service_id:String}")
    base_where_parts = (
        ([base_pub_scope] if base_pub_scope else [])
        + ([batch_fence] if include_batch_fence and batch_fence else [])
        + ([f"({extra_where})"] if extra_where else [])
        + ["(b.bucket_start, b.batch_id) NOT IN (SELECT bucket_start, batch_id FROM latest_markers)"]
    )
    repair_where_parts = (
        ([repair_pub_scope] if repair_pub_scope else [])
        + ([_scoped_repair_batch_fence(batch_fence)] if include_batch_fence and batch_fence else [])
        + ([f"({extra_where})"] if extra_where else [])
    )
    repair_where_sql = f" WHERE {' AND '.join(repair_where_parts)}" if repair_where_parts else ""
    unsettled_out_cols = tuple(dict.fromkeys((*out_cols, "batch_id")))
    unsettled_cols_sql = ", ".join(unsettled_out_cols)
    repair_inner_cols = ", ".join(dict.fromkeys(("bucket_start", "batch_id", "repair_generation", *unsettled_out_cols)))
    repair_outer_cols = ", ".join(f"r.{c}" for c in unsettled_out_cols)
    # Aggregate repair_marker without FINAL (PK + version only) while keeping FINAL on
    # repair so duplicate inserts at the same generation cannot double-count.
    # Omit service_id from latest_markers joins/NOT IN tuples (all branches PREWHERE service_id)
    # so lookups hash fixed-width (bucket_start, batch_id) keys, keep repair_generation strictly
    # in the post-FINAL INNER JOIN, and fence base and repair per branch when fencing locally
    # so the unscoped publication set is never pushed into v2_repair FINAL.
    unsettled_union = (
        "WITH latest_markers AS ("
        "SELECT bucket_start, batch_id, max(repair_generation) AS repair_generation "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} PREWHERE {marker_prewhere} "
        "GROUP BY bucket_start, batch_id"
        ") "
        f"SELECT {unsettled_cols_sql} FROM {ROLLUP_BASE_TABLE} AS b "
        f"PREWHERE {table_prewhere} "
        f"WHERE {' AND '.join(base_where_parts)} "
        "UNION ALL "
        f"SELECT {repair_outer_cols} FROM ("
        f"SELECT {repair_inner_cols} FROM {ROLLUP_REPAIR_TABLE} FINAL "
        f"PREWHERE {table_prewhere} "
        "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)"
        f"{repair_where_sql}"
        ") AS r INNER JOIN latest_markers AS m "
        "ON r.bucket_start = m.bucket_start "
        "AND r.batch_id = m.batch_id AND r.repair_generation = m.repair_generation"
    )
    if include_batch_fence:
        unsettled_sql = f"SELECT {cols} FROM ({unsettled_union})"
    else:
        unsettled_sql = unsettled_union
    return settled_sql, unsettled_sql, batch_fence


def scoped_effective_rollup_from_sql(
    shape: str | None,
    start_param: str,
    end_param: str,
    *,
    columns: Sequence[str] | None = None,
    extra_prewhere: str = "",
    table_extra_prewhere: str = "",
    ts_type: str = "DateTime64(3)",
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
) -> str:
    """Derived table matching ``request_insight_hourly_v2_effective`` with PK ``PREWHERE`` pushdown."""
    settled_sql, unsettled_sql, _ = _scoped_effective_rollup_branches(
        shape,
        start_param,
        end_param,
        columns=columns,
        extra_prewhere=extra_prewhere,
        table_extra_prewhere=table_extra_prewhere,
        ts_type=ts_type,
        settled_hours=settled_hours,
        unsettled_spans=unsettled_spans,
        include_batch_fence=True,
    )
    if settled_sql and unsettled_sql:
        return f"({settled_sql} UNION ALL {unsettled_sql}) AS eff"
    return f"({settled_sql or unsettled_sql}) AS eff"


def _to_rollup(expr: str) -> str:
    return _CF_KEY.sub(lambda m: f"cf_{m.group(1)}", expr)


def fields_read(detection: Detection) -> set[str]:
    """Request fields a detection's base projection and filters read."""
    fields: set[str] = set()
    for column in detection.columns:
        fields.update(_CF_KEY.findall(COLUMNS[column]))
        if column in _FACT_COLUMNS:
            fields.add(column)
    for text in (detection.row_filter, detection.prewhere):
        fields.update(_CF_KEY.findall(text))
        fields.update(name for name in _FACT_COLUMNS if re.search(rf"\b{name}\b", text))
    return fields


def count_to_sum(sql: str) -> str:
    """Rewrite request counts as sums of the per-row weight ``n`` (1 for raw rows, the hourly count otherwise)."""
    return sql.replace("countIf(", "sumIf(n, ").replace("count()", "sum(n)")


def rollup_problems(detection: Detection, shape: str) -> list[str]:
    """Why ``detection`` cannot read ``shape`` exactly; empty when it can."""
    problems: list[str] = []
    if detection.window_only:
        problems.append("reads no baseline")
    missing = fields_read(detection) - set(ROLLUP_SHAPES[shape])
    if missing:
        problems.append(f"fields {sorted(missing)} are not in shape {shape}")
    for text in [COLUMNS[c] for c in detection.columns] + [detection.row_filter, detection.prewhere]:
        if _NON_ROLLUP_SOURCES.search(_to_rollup(text)):
            problems.append(f"reads a raw-only column: {text}")
    body = _WINDOW_AVG.sub("", count_to_sum(detection.sql))
    for pattern in (re.compile(r"\bcount\w*\s*\("), _UNSAFE_AGGREGATE, _NON_WEIGHT_SUM):
        if bad := pattern.search(body):
            problems.append(f"aggregate is not a request count: {bad.group(0)}")
    return problems


def _rollup_hour_sample_clause_and_weight(
    rollup_span: tuple[datetime, datetime] | None,
    *,
    sampled: bool,
    baseline_hours: float,
) -> tuple[str, str]:
    """Build contiguous hour-bucket PK range predicates for long sampled rollup scans."""
    if not sampled or baseline_hours < 72.0 or rollup_span is None:
        return "", "request_count AS n"
    start_ts = int(_utc(rollup_span[0]).timestamp())
    end_ts = int(_utc(rollup_span[1]).timestamp())
    total_h = (end_ts - start_ts) // 3600
    if total_h < 72:
        return "", "request_count AS n"
    stride = 8 if total_h >= 336 else 4
    sampled_h = max(1, total_h // stride)
    n_win = min(14, sampled_h)
    windows: list[tuple[int, int]] = []
    for i in range(n_win):
        slot_lo_h = i * total_h // n_win
        slot_hi_h = total_h if i == n_win - 1 else (i + 1) * total_h // n_win
        win_h = sampled_h * (i + 1) // n_win - sampled_h * i // n_win
        win_h = max(1, min(win_h, slot_hi_h - slot_lo_h))
        slack_h = (slot_hi_h - slot_lo_h) - win_h
        offset_h = ((i * 13) % 24) * slack_h // 24 if slack_h > 0 else 0
        h_lo = start_ts + (slot_lo_h + offset_h) * 3600
        windows.append((h_lo, h_lo + win_h * 3600))
    clause = f" AND {pk_range_or_expr(windows, column='bucket_start')}"
    weight = (
        f"request_count * {total_h // sampled_h} AS n"
        if total_h % sampled_h == 0
        else f"toFloat64(round(request_count * {total_h / sampled_h:.6f})) AS n"
    )
    return clause, weight


def _window_rollup_clauses(
    *,
    row_sample_stride: int,
    window_start: datetime | None,
    window_end: datetime | None,
    window_rollup_span: tuple[datetime, datetime] | None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None,
    window_settled_hours: Sequence[tuple[int, int]] | None,
    uncovered_window_rows: float | None,
) -> tuple[int, str, str, str]:
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    keep_exact_tail = (
        bool(w_spans) and uncovered_window_rows is not None and uncovered_window_rows <= UNCOVERED_WINDOW_EXACT_MAX_ROWS
    )
    w_stride = max(1, row_sample_stride) if not keep_exact_tail else 1
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
            window_rollup_span=window_rollup_span if len(w_spans) <= 1 else None,
            window_rollup_spans=w_spans if len(w_spans) > 1 else None,
        )
        if w_stride > 1
        else ""
    )
    w_spans_sec = [(int(_utc(s).timestamp()), int(_utc(e).timestamp())) for s, e in w_spans]
    w_extra_prewhere = (
        f" AND {pk_range_or_expr(w_spans_sec, column='bucket_start')}"
        if len(w_spans_sec) > 1 and not window_settled_hours
        else ""
    )
    w_exclude = (
        f" AND NOT ({pk_range_or_expr(w_spans_sec)})"
        if len(w_spans_sec) > 1
        else " AND (event_timestamp < {w_rollup_start:DateTime64(3)} OR event_timestamp >= {w_rollup_end:DateTime64(3)})"
    )
    return w_stride, w_only_sample, w_extra_prewhere, w_exclude


def _error_spikes_mixed_window_body(
    shape: str,
    *,
    target: str,
    pk_scope: str,
    batch_fence: str,
    w_exclude: str,
    w_only_sample: str,
    w_extra_prewhere: str,
    window_settled_hours: Sequence[tuple[int, int]] | None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None,
) -> str:
    w_err_eff = scoped_effective_rollup_from_sql(
        shape,
        "w_rollup_start",
        "w_rollup_end",
        columns=("url", "cf_status", "request_count"),
        extra_prewhere=w_extra_prewhere,
        settled_hours=window_settled_hours,
        unsettled_spans=window_unsettled_spans,
    )
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    return (
        "SELECT DISTINCT url FROM ("
        f"SELECT DISTINCT url FROM {target} PREWHERE {pk_scope} "
        f"AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_exclude}{w_only_sample} "
        f"AND {_column_expr('status', target)} >= 500{where_sql} "
        "UNION ALL "
        f"SELECT DISTINCT url FROM {w_err_eff} WHERE toInt32OrZero(cf_status) >= 500"
        ")"
    )


def new_probe_urls_mixed_window_sql(
    detection: Detection,
    shape: str,
    *,
    row_sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    table: str | None = None,
    has_url_is_probe: bool = False,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
) -> str:
    """Phase 1 for mixed rollup+raw ``new_probe_urls``: distinct probe URLs in the evaluation window."""
    target = request_facts_read_table() if table is None else table
    _, w_only_sample, w_extra_prewhere, w_exclude = _window_rollup_clauses(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        window_settled_hours=window_settled_hours,
        uncovered_window_rows=uncovered_window_rows,
    )
    scope = " AND ".join(visible_fact_clauses("request", table=target))
    row_filter = f" AND ({detection.row_filter})" if detection.row_filter else ""
    rollup_filter = f" AND ({_to_rollup(detection.prewhere)})" if detection.prewhere else ""
    raw_prewhere_expr = _prewhere_for_table("new_probe_urls", detection.prewhere, target)
    raw_prewhere = f" PREWHERE {raw_prewhere_expr}" if raw_prewhere_expr else ""
    use_url_probe_col = target == REQUEST_FACTS_V2_TABLE and has_url_is_probe
    lead_prewhere = f" PREWHERE {_URL_IS_PROBE_PREWHERE}" if use_url_probe_col else raw_prewhere
    lead_probe_where = f" AND ({raw_prewhere_expr})" if use_url_probe_col and raw_prewhere_expr else ""
    probe_rollup_where = f"{rollup_filter}{_to_rollup(row_filter)}"
    probe_cols = rollup_needed_columns(probe_rollup_where, "url")
    w_probe_eff = scoped_effective_rollup_from_sql(
        shape,
        "w_rollup_start",
        "w_rollup_end",
        columns=probe_cols,
        extra_prewhere=w_extra_prewhere,
        settled_hours=window_settled_hours,
        unsettled_spans=window_unsettled_spans,
    )
    return (
        "/* insight:new_probe_urls_window */ SELECT DISTINCT url FROM ("
        f"SELECT url FROM {w_probe_eff} WHERE url != ''{probe_rollup_where} "
        "UNION ALL "
        f"SELECT url FROM {target}{lead_prewhere} "
        f"WHERE {scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_exclude}{w_only_sample}"
        f"{lead_probe_where}{row_filter} AND url != ''"
        ")"
    )


def error_spikes_mixed_window_sql(
    shape: str,
    *,
    row_sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    table: str | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
) -> str:
    """Phase 1 for mixed rollup+raw ``error_spikes``: distinct URLs with status >= 500 in the window."""
    target = request_facts_read_table() if table is None else table
    _, w_only_sample, w_extra_prewhere, w_exclude = _window_rollup_clauses(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        window_settled_hours=window_settled_hours,
        uncovered_window_rows=uncovered_window_rows,
    )
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    body = _error_spikes_mixed_window_body(
        shape,
        target=target,
        pk_scope=pk_scope,
        batch_fence=batch_fence,
        w_exclude=w_exclude,
        w_only_sample=w_only_sample,
        w_extra_prewhere=w_extra_prewhere,
        window_settled_hours=window_settled_hours,
        window_unsettled_spans=window_unsettled_spans,
    )
    return f"/* insight:error_spikes_window */ {body}"


def error_spikes_mixed_window_qual_sql(
    shape: str,
    err_in_sql: str,
    *,
    row_sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    filter_clause: str = "",
    table: str | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
) -> str:
    """Phase 1b for mixed rollup+raw ``error_spikes``: URLs passing ``_error_spike`` window floor."""
    target = request_facts_read_table() if table is None else table
    has_w_rollup = bool(window_rollup_spans) or window_rollup_span is not None
    w_stride, w_only_sample, w_extra_prewhere, w_exclude = _window_rollup_clauses(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        window_rollup_span=window_rollup_span,
        window_rollup_spans=window_rollup_spans,
        window_settled_hours=window_settled_hours,
        uncovered_window_rows=uncovered_window_rows,
    )
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    base_weight = _sample_weight_sql(target)
    raw_weight = f"toFloat64({w_stride}) * ({base_weight}) AS n" if w_stride > 1 else f"{base_weight} AS n"
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    status_expr = _column_expr("status", target)
    w_excl_sql = w_exclude if has_w_rollup else ""
    raw_branch = (
        f"SELECT url, {status_expr} AS status, {raw_weight} "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_excl_sql}{w_only_sample} "
        f"AND url IN {err_in_sql}{filter_pred}{where_sql}"
    )
    if has_w_rollup:
        w_eff = scoped_effective_rollup_from_sql(
            shape,
            "w_rollup_start",
            "w_rollup_end",
            columns=("url", "cf_status", "request_count"),
            extra_prewhere=w_extra_prewhere,
            table_extra_prewhere=f" AND url IN {err_in_sql}",
            settled_hours=window_settled_hours,
            unsettled_spans=window_unsettled_spans,
        )
        src = f"{raw_branch} UNION ALL SELECT url, toInt32OrNull(cf_status) AS status, request_count AS n FROM {w_eff}"
    else:
        src = raw_branch
    return (
        "/* insight:error_spikes_window_qual */ "
        f"SELECT url FROM ({src}) GROUP BY url "
        "HAVING sum(n) >= 3 AND sumIf(n, status >= 500) * 1.0 / nullIf(sum(n), 0) >= 0.05"
    )


def rollup_base_sql(
    detection: Detection,
    insight_id: str,
    shape: str,
    *,
    row_sample_stride: int = 1,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    table: str | None = None,
    has_url_is_probe: bool = False,
    rollup_span: tuple[datetime, datetime] | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
    window_settled_hours: Sequence[tuple[int, int]] | None = None,
    window_unsettled_spans: Sequence[tuple[int, int]] | None = None,
    uncovered_window_rows: float | None = None,
    url_in_sql: str | None = None,
) -> str:
    """Like ``_base_sql`` but baseline hours in [rollup_start, rollup_end) come from the rollup.

    Baselines are never sampled so results do not depend on rollup coverage. When
    ``row_sample_stride > 1`` is passed for supported window-sampled detections, only the
    uncovered window portion is granule-sampled and weighted identically in ``raw``.
    """
    if problems := rollup_problems(detection, shape):
        raise ValueError(f"{insight_id} cannot use the {shape} rollup: {'; '.join(problems)}")
    target = request_facts_read_table() if table is None else table
    is_probe_urls = insight_id == "new_probe_urls"
    b_spans = list(rollup_spans) if rollup_spans else ([rollup_span] if rollup_span is not None else [])
    w_spans = (
        list(window_rollup_spans)
        if window_rollup_spans
        else ([window_rollup_span] if window_rollup_span is not None else [])
    )
    has_w_rollup = bool(w_spans)
    keep_exact_tail = (
        has_w_rollup and uncovered_window_rows is not None and uncovered_window_rows <= UNCOVERED_WINDOW_EXACT_MAX_ROWS
    )
    w_stride = (
        max(1, row_sample_stride)
        if insight_id
        in ("error_spikes", "new_probe_urls", "referer_monoculture", "ua_monoculture", "waf_signal_spikes")
        and not keep_exact_tail
        else 1
    )
    use_b_rollup = bool(b_spans) or not has_w_rollup
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
            window_rollup_span=window_rollup_span if len(w_spans) <= 1 else None,
            window_rollup_spans=w_spans if len(w_spans) > 1 else None,
        )
        if w_stride > 1
        else ""
    )
    w_time_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=False,
            window_start=window_start,
            window_end=window_end,
            rollup_span=rollup_span if (use_b_rollup and len(b_spans) <= 1) else None,
            rollup_spans=b_spans if (use_b_rollup and len(b_spans) > 1) else None,
            window_rollup_span=window_rollup_span if len(w_spans) <= 1 else None,
            window_rollup_spans=w_spans if len(w_spans) > 1 else None,
        )
        if w_stride > 1
        else ""
    )
    b_spans_sec = [(int(_utc(s).timestamp()), int(_utc(e).timestamp())) for s, e in b_spans]
    w_spans_sec = [(int(_utc(s).timestamp()), int(_utc(e).timestamp())) for s, e in w_spans]
    b_extra_prewhere = (
        f" AND {pk_range_or_expr(b_spans_sec, column='bucket_start')}"
        if len(b_spans_sec) > 1 and not settled_hours
        else ""
    )
    w_extra_prewhere = (
        f" AND {pk_range_or_expr(w_spans_sec, column='bucket_start')}"
        if len(w_spans_sec) > 1 and not window_settled_hours
        else ""
    )
    b_exclude = (
        ""
        if not use_b_rollup
        else (
            f" AND NOT ({pk_range_or_expr(b_spans_sec)})"
            if len(b_spans_sec) > 1
            else " AND (event_timestamp < {rollup_start:DateTime64(3)} OR event_timestamp >= {rollup_end:DateTime64(3)})"
        )
    )
    w_exclude = (
        ""
        if not has_w_rollup
        else (
            f" AND NOT ({pk_range_or_expr(w_spans_sec)})"
            if len(w_spans_sec) > 1
            else " AND (event_timestamp < {w_rollup_start:DateTime64(3)} OR event_timestamp >= {w_rollup_end:DateTime64(3)})"
        )
    )
    raw_projection = ", ".join(f"{_column_expr(c, target)} AS {c}" for c in detection.columns)
    rollup_projection = ", ".join(
        "CAST(NULL, 'Nullable(Int32)') AS status"
        if is_probe_urls and c == "status"
        else f"{_to_rollup(COLUMNS[c])} AS {c}"
        for c in detection.columns
    )
    w_rollup_projection = ", ".join(f"{_to_rollup(COLUMNS[c])} AS {c}" for c in detection.columns)
    row_filter = f" AND ({detection.row_filter})" if detection.row_filter else ""
    rollup_filter = f" AND ({_to_rollup(detection.prewhere)})" if detection.prewhere else ""
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    scope = " AND ".join(visible_fact_clauses("request", table=target))
    raw_prewhere_expr = _prewhere_for_table(insight_id, detection.prewhere, target)
    raw_prewhere = f" PREWHERE {raw_prewhere_expr}" if raw_prewhere_expr else ""
    base_weight = _sample_weight_sql(target)
    raw_weight = (
        f"if(event_timestamp >= {{window_start:DateTime64(3)}}, toFloat64({w_stride}), toFloat64(1)) * ({base_weight}) AS n"
        if w_stride > 1
        else f"{base_weight} AS n"
    )
    probe_cte = ""
    if is_probe_urls:
        use_url_probe_col = target == REQUEST_FACTS_V2_TABLE and has_url_is_probe
        lead_prewhere = f" PREWHERE {_URL_IS_PROBE_PREWHERE}" if use_url_probe_col else raw_prewhere
        lead_probe_where = f" AND ({raw_prewhere_expr})" if use_url_probe_col and raw_prewhere_expr else ""
        if has_w_rollup:
            probe_rollup_where = f"{rollup_filter}{_to_rollup(row_filter)}"
            probe_cols = rollup_needed_columns(probe_rollup_where, "url")
            w_probe_eff = scoped_effective_rollup_from_sql(
                shape,
                "w_rollup_start",
                "w_rollup_end",
                columns=probe_cols,
                extra_prewhere=w_extra_prewhere,
                settled_hours=window_settled_hours,
                unsettled_spans=window_unsettled_spans,
            )
            probe_cte = (
                "probe_w_urls AS (SELECT url FROM ("
                f"SELECT url, toUInt8(1) AS in_w, toUInt8(0) AS in_pre FROM {w_probe_eff} "
                f"WHERE url != ''{probe_rollup_where} "
                "UNION ALL "
                "SELECT url, toUInt8(event_timestamp >= {window_start:DateTime64(3)}) AS in_w, "
                "toUInt8(event_timestamp < {window_start:DateTime64(3)}) AS in_pre "
                f"FROM {target}{lead_prewhere} "
                f"WHERE {scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
                "AND event_timestamp >= ({window_start:DateTime64(3)} - INTERVAL 2 HOUR) "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_exclude}{w_time_sample}"
                f"{lead_probe_where}{row_filter} AND url != '' "
                "GROUP BY url, in_w, in_pre"
                ") GROUP BY url HAVING max(in_w) > 0 AND max(in_pre) = 0), "
            )
        else:
            probe_cte = (
                f"probe_w_urls AS (SELECT DISTINCT url FROM {target}{lead_prewhere} "
                f"WHERE {scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
                "AND event_timestamp >= ({window_start:DateTime64(3)} - INTERVAL 2 HOUR) "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_time_sample}{lead_probe_where}{row_filter} "
                "GROUP BY url HAVING sumIf(toUInt64(1), event_timestamp >= {window_start:DateTime64(3)}) > 0 "
                "AND sumIf(toUInt64(1), event_timestamp < {window_start:DateTime64(3)}) = 0), "
            )
        raw_prewhere = (
            f" PREWHERE {_URL_IS_PROBE_PREWHERE} AND url IN (SELECT url FROM probe_w_urls)"
            if use_url_probe_col
            else " PREWHERE url IN (SELECT url FROM probe_w_urls)"
        )
        rollup_filter = " AND url IN (SELECT url FROM probe_w_urls)"
        probe_filter = ""
    elif insight_id == "error_spikes":
        if url_in_sql is not None:
            probe_cte = ""
            probe_filter = ""
        elif has_w_rollup:
            err_body = _error_spikes_mixed_window_body(
                shape,
                target=target,
                pk_scope=pk_scope,
                batch_fence=batch_fence,
                w_exclude=w_exclude,
                w_only_sample=w_only_sample,
                w_extra_prewhere=w_extra_prewhere,
                window_settled_hours=window_settled_hours,
                window_unsettled_spans=window_unsettled_spans,
            )
            probe_cte = f"err_w_urls AS ({err_body}), "
            probe_filter = " AND url IN (SELECT url FROM err_w_urls)"
        else:
            err_where_sql = f" WHERE {batch_fence}" if batch_fence else ""
            probe_cte = (
                f"err_w_urls AS (SELECT DISTINCT url FROM {target} PREWHERE {pk_scope} "
                f"AND event_timestamp >= {{window_start:DateTime64(3)}} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
                f"AND {_column_expr('status', target)} >= 500{err_where_sql}), "
            )
            probe_filter = " AND url IN (SELECT url FROM err_w_urls)"
    else:
        probe_filter = ""
    rollup_table_extra_prewhere = f" AND url IN {url_in_sql}" if (insight_id == "error_spikes" and url_in_sql) else ""
    rollup_where = f"{rollup_filter}{_to_rollup(row_filter)}{probe_filter}".removeprefix(" AND ")
    rollup_where_sql = f" WHERE {rollup_where}" if rollup_where else ""
    needed_cols = rollup_needed_columns(rollup_projection, rollup_where)
    w_needed_cols = (
        rollup_needed_columns(w_rollup_projection, rollup_where) if is_probe_urls and has_w_rollup else needed_cols
    )
    b_rollup = (
        f" UNION ALL SELECT {rollup_projection}, toUInt8(1) AS is_b, toUInt8(0) AS is_w, request_count AS n "
        f"FROM {
            scoped_effective_rollup_from_sql(
                shape,
                'rollup_start',
                'rollup_end',
                columns=needed_cols,
                extra_prewhere=b_extra_prewhere,
                table_extra_prewhere=rollup_table_extra_prewhere,
                settled_hours=settled_hours,
                unsettled_spans=unsettled_spans,
            )
        }"
        f"{rollup_where_sql}"
        if use_b_rollup
        else ""
    )
    w_rollup = (
        f" UNION ALL SELECT {w_rollup_projection}, toUInt8(0) AS is_b, toUInt8(1) AS is_w, request_count AS n "
        f"FROM {
            scoped_effective_rollup_from_sql(
                shape,
                'w_rollup_start',
                'w_rollup_end',
                columns=w_needed_cols,
                extra_prewhere=w_extra_prewhere,
                table_extra_prewhere=rollup_table_extra_prewhere,
                settled_hours=window_settled_hours,
                unsettled_spans=window_unsettled_spans,
            )
        }"
        f"{rollup_where_sql}"
        if has_w_rollup
        else ""
    )
    if insight_id == "error_spikes":
        raw_pre_parts = [
            pk_scope,
            f"event_timestamp >= {{baseline_start:DateTime64(3)}} AND event_timestamp < {{window_end:DateTime64(3)}}{w_time_sample}{b_exclude}{w_exclude}",
        ]
        if raw_prewhere_expr:
            raw_pre_parts.append(f"({raw_prewhere_expr})")
        raw_pre_parts.append(
            f"url IN {url_in_sql}" if url_in_sql is not None else "url IN (SELECT url FROM err_w_urls)"
        )
        raw_where_parts = [p for p in (batch_fence, f"({detection.row_filter})" if detection.row_filter else "") if p]
        raw_where_sql = f" WHERE {' AND '.join(raw_where_parts)}" if raw_where_parts else ""
        raw = (
            f"SELECT {raw_projection}, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w, {raw_weight} "
            f"FROM {target} PREWHERE {' AND '.join(raw_pre_parts)}{raw_where_sql}"
        )
    else:
        raw = (
            f"SELECT {raw_projection}, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w, {raw_weight} "
            f"FROM {target}{raw_prewhere} WHERE {scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_time_sample}{row_filter}"
            f"{b_exclude}{w_exclude}{probe_filter}"
        )
    body_sql = count_to_sum(detection.sql).replace("__W_SCALE__", "")
    if is_probe_urls:
        # Weight error rate by n so pre-aggregated window rollup rows and sampled raw rows share exact weight.
        body_sql = body_sql.replace(
            "avgIf(if(status >= 400, 1.0, 0.0), is_w) * 100",
            "sumIf(if(status >= 400, n, 0.0), is_w) / nullIf(sumIf(n, is_w), 0) * 100",
        )
    return f"/* insight:{insight_id} */ WITH {probe_cte}base AS ({raw}{b_rollup}{w_rollup}) {body_sql}"


def coverage_sql() -> str:
    """Per shape and hour: visible rollup request count and batch checksum (matches the history query's)."""
    scope = " AND ".join(visible_fact_clauses("request", table=ROLLUP_TABLE))
    return (
        "/* insight:rollup_coverage */ SELECT shape, toUInt32(toUnixTimestamp(bucket_start)) AS hour, "
        "sum(row_count) AS covered_rows, sum(cityHash64(batch_id) * row_count) AS batch_checksum "
        f"FROM {ROLLUP_TABLE} WHERE {scope} "
        "AND bucket_start >= {coverage_start:DateTime64(3)} AND bucket_start < {coverage_end:DateTime64(3)} "
        "GROUP BY shape, hour"
    )


def repair_marker_exists_sql() -> str:
    """Conservative check for any repair marker in [min_span, max_span) without FINAL."""
    return (
        f"/* insight:rollup_repair_markers */ SELECT 1 FROM {ROLLUP_REPAIR_MARKER_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {min_span:DateTime64(3)} "
        "AND bucket_start < {max_span:DateTime64(3)} "
        "LIMIT 1"
    )


def repair_marker_hours_sql(hour_spans: Sequence[tuple[int, int]] | None = None) -> str:
    """Distinct UTC hour timestamps holding any repair marker in ``hour_spans`` without FINAL."""
    span_clause = f" AND {pk_range_or_expr(list(hour_spans), column='bucket_start')}" if hour_spans else ""
    return (
        "/* insight:rollup_repair_markers */ "
        "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour "
        f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
        "PREWHERE service_id={service_id:String} "
        "AND bucket_start >= {min_span:DateTime64(3)} "
        f"AND bucket_start < {{max_span:DateTime64(3)}}{span_clause}"
    )


def coverage_sql_for_spans(
    hour_spans: Sequence[tuple[int, int]] | None = None,
    *,
    table: str = ROLLUP_TABLE,
    scoped_effective: bool = False,
    settled_hours: Sequence[tuple[int, int]] | None = None,
    unsettled_spans: Sequence[tuple[int, int]] | None = None,
) -> str:
    """Like ``coverage_sql`` but hashes each ``batch_id`` once per hour and prunes to uncached spans."""
    if table not in (ROLLUP_TABLE, ROLLUP_BASE_TABLE):
        raise ValueError(f"Unsupported rollup coverage table: {table!r}")
    settled_pairs = tuple((int(h), int(g)) for h, g in settled_hours) if settled_hours else ()
    if settled_pairs:
        if table != ROLLUP_TABLE:
            raise ValueError("settled_hours is only supported for ROLLUP_TABLE")
        if any(g <= 0 for _, g in settled_pairs):
            raise ValueError("Settled rollup generations must be positive")
        if unsettled_spans is None:
            raise ValueError("unsettled_spans is required when settled_hours is provided")
    elif unsettled_spans is not None and len(unsettled_spans) == 0:
        raise ValueError("At least one of settled_hours or unsettled_spans must be non-empty")
    scope_clauses = visible_fact_clauses("request", table=table)
    scope = " AND ".join(scope_clauses)
    non_pk_scope = " AND ".join(c for c in scope_clauses if c != "service_id={service_id:String}")
    span_clause = f" AND {pk_range_or_expr(list(hour_spans), column='bucket_start')}" if hour_spans else ""
    shapes_sql = ", ".join(f"'{shape}'" for shape in ROLLUP_SHAPES)
    settled_sql = ""
    if settled_pairs:
        settled_pairs_sql = ", ".join(f"(toDateTime({h}, 'UTC'), toUInt64({g}))" for h, g in settled_pairs)
        settled_sql = (
            "SELECT toLowCardinality(shape) AS shape, toUInt32(toUnixTimestamp(bucket_start)) AS hour, "
            "source_rows AS covered_rows, batch_checksum "
            "FROM ("
            "SELECT DISTINCT bucket_start, source_rows, batch_checksum "
            f"FROM {SETTLED_ROLLUP_MARKER_TABLE} "
            "PREWHERE service_id={service_id:String} "
            f"AND (bucket_start, generation) IN ({settled_pairs_sql}) "
            "AND bucket_start >= {coverage_start:DateTime64(3)} "
            f"AND bucket_start < {{coverage_end:DateTime64(3)}}{span_clause} "
            "AND source_rows > 0"
            ") "
            f"ARRAY JOIN [{shapes_sql}] AS shape"
        )
        if not unsettled_spans:
            return f"/* insight:rollup_coverage */ {settled_sql}"
        unsettled_clause = f"{span_clause} AND {pk_range_or_expr(list(unsettled_spans), column='bucket_start')}"
    else:
        unsettled_clause = span_clause
    pk_prewhere = (
        f"service_id={{service_id:String}} AND shape IN ({shapes_sql}) "
        "AND bucket_start >= {coverage_start:DateTime64(3)} "
        f"AND bucket_start < {{coverage_end:DateTime64(3)}}{unsettled_clause}"
    )
    settled_union = f" UNION ALL {settled_sql}" if settled_sql else ""
    if scoped_effective and table == ROLLUP_TABLE:
        base_scope_clauses = visible_fact_clauses("request", table=ROLLUP_BASE_TABLE)
        base_non_pk_scope = " AND ".join(c for c in base_scope_clauses if c != "service_id={service_id:String}")
        # Aggregate repair_marker without FINAL (PK + version only) while keeping FINAL on
        # repair so duplicate inserts at the same generation cannot double-count.
        # Split base into clean vs marker-overlapping hours, and prune repair FINAL to marked
        # (bucket_start, batch_id) pairs in PREWHERE before merging the 21-column sort key.
        return (
            "/* insight:rollup_coverage */ WITH latest_markers AS ("
            "SELECT service_id, bucket_start, batch_id, max(repair_generation) AS repair_generation "
            f"FROM {ROLLUP_REPAIR_MARKER_TABLE} "
            "PREWHERE service_id={service_id:String} "
            "AND bucket_start >= {coverage_start:DateTime64(3)} "
            f"AND bucket_start < {{coverage_end:DateTime64(3)}}{unsettled_clause} "
            "GROUP BY service_id, bucket_start, batch_id"
            ") SELECT shape, hour, "
            "sum(batch_rows) AS covered_rows, sum(cityHash64(batch_id) * batch_rows) AS batch_checksum "
            "FROM (SELECT shape, toUInt32(toUnixTimestamp(bucket_start)) AS hour, batch_id, "
            "sum(row_count) AS batch_rows FROM ("
            "SELECT shape, bucket_start, batch_id, row_count "
            f"FROM {ROLLUP_BASE_TABLE} AS b PREWHERE {pk_prewhere} WHERE {base_non_pk_scope} "
            "AND b.bucket_start NOT IN (SELECT DISTINCT bucket_start FROM latest_markers) "
            "UNION ALL "
            "SELECT shape, bucket_start, batch_id, row_count "
            f"FROM {ROLLUP_BASE_TABLE} AS b PREWHERE {pk_prewhere} WHERE {base_non_pk_scope} "
            "AND b.bucket_start IN (SELECT DISTINCT bucket_start FROM latest_markers) "
            "AND (b.service_id, b.bucket_start, b.batch_id) NOT IN ("
            "SELECT service_id, bucket_start, batch_id FROM latest_markers) "
            "UNION ALL "
            "SELECT r.shape, r.bucket_start, r.batch_id, r.row_count FROM ("
            "SELECT service_id, bucket_start, batch_id, repair_generation, shape, row_count "
            f"FROM {ROLLUP_REPAIR_TABLE} FINAL PREWHERE {pk_prewhere} "
            "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers) "
            f"WHERE {non_pk_scope}"
            ") AS r INNER JOIN latest_markers AS m "
            "ON r.service_id = m.service_id AND r.bucket_start = m.bucket_start "
            "AND r.batch_id = m.batch_id AND r.repair_generation = m.repair_generation"
            f") GROUP BY shape, hour, batch_id) GROUP BY shape, hour{settled_union}"
        )
    if table == ROLLUP_BASE_TABLE:
        return (
            "/* insight:rollup_coverage */ SELECT shape, hour, "
            "sum(batch_rows) AS covered_rows, sum(cityHash64(batch_id) * batch_rows) AS batch_checksum "
            "FROM (SELECT shape, toUInt32(toUnixTimestamp(bucket_start)) AS hour, batch_id, "
            "sum(row_count) AS batch_rows "
            f"FROM {table} PREWHERE {pk_prewhere} WHERE {non_pk_scope} "
            "GROUP BY shape, hour, batch_id) GROUP BY shape, hour"
        )
    return (
        "/* insight:rollup_coverage */ SELECT shape, hour, "
        "sum(batch_rows) AS covered_rows, sum(cityHash64(batch_id) * batch_rows) AS batch_checksum "
        "FROM (SELECT shape, toUInt32(toUnixTimestamp(bucket_start)) AS hour, batch_id, "
        "sum(row_count) AS batch_rows "
        f"FROM {table} WHERE {scope} AND shape IN ({shapes_sql}) "
        "AND bucket_start >= {coverage_start:DateTime64(3)} AND bucket_start < {coverage_end:DateTime64(3)}"
        f"{unsettled_clause} GROUP BY shape, hour, batch_id) GROUP BY shape, hour{settled_union}"
    )


_utc = ensure_utc


def baseline_hours_span(baseline_start: datetime, window_start: datetime) -> tuple[datetime, datetime]:
    """Whole hours inside [baseline_start, window_start): the only hours the rollup may replace."""
    return ceil_utc_hour(baseline_start), floor_utc_hour(window_start)


HourTotals = Mapping[int, tuple[int, int]]


def hour_totals(rows: Iterable[tuple[object, object, object]]) -> dict[int, tuple[int, int]]:
    return {int(str(hour)): (int(str(count)), int(str(checksum))) for hour, count, checksum in rows}


def covered_spans(
    baseline_start: datetime, window_start: datetime, raw: HourTotals, rollup: HourTotals
) -> list[tuple[datetime, datetime]]:
    """All contiguous runs of whole hours whose rollup totals equal the raw totals and hold any rows."""
    first, end = baseline_hours_span(baseline_start, window_start)
    spans: list[tuple[datetime, datetime]] = []
    run_start: int | None = None
    run_rows = 0
    hour = int(first.timestamp())
    stop = int(end.timestamp())
    while hour <= stop:
        totals = raw.get(hour, (0, 0))
        if hour < stop and totals == rollup.get(hour, (0, 0)):
            if run_start is None:
                run_start, run_rows = hour, 0
            run_rows += totals[0]
        else:
            if run_start is not None and run_rows:
                spans.append((datetime.fromtimestamp(run_start, UTC), datetime.fromtimestamp(hour, UTC)))
            run_start = None
        hour += 3600
    return spans


def covered_span(
    baseline_start: datetime, window_start: datetime, raw: HourTotals, rollup: HourTotals
) -> tuple[datetime, datetime] | None:
    """Longest run of whole baseline hours whose rollup totals equal the raw totals, if it holds any rows."""
    spans = covered_spans(baseline_start, window_start, raw, rollup)
    if not spans:
        return None
    return max(spans, key=lambda sp: sp[1] - sp[0])
