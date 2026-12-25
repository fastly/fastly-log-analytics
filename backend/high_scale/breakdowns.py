"""Declarative Top-K dimension breakdown SQL builders for High-Scale ClickHouse readers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.high_scale._common import (
    _BOOLEAN_DIMENSIONS,
    _COLUMNS,
    _ROUNDED_INT_DIMENSIONS,
    _VIRTUAL_CSV_COLUMNS,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    normalize_request_dimension_values,
    v2_typed_cf_string_expr,
)


def _default_breakdown_shaper(
    spec: DimensionBreakdownSpec,
    key: Any,
    ip_count: Any,
    request_count: int,
    total_requests: int = 0,
) -> dict[str, Any]:
    norm = normalize_request_dimension_values(spec.cf_key, key)
    display_key = norm[0] if norm else key
    reqs = int(request_count or 0)
    row: dict[str, Any] = {
        spec.key_alias: display_key,
        "request_count": reqs,
    }
    if spec.include_uniq_ip:
        row["ip_count"] = int(ip_count or 0)
    if spec.include_share_pct:
        row["share_pct"] = round(reqs * 100.0 / total_requests, 2) if total_requests > 0 else 0.0
    return row


def _breakdown_sql_col(spec: DimensionBreakdownSpec, *, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    if spec.cf_key in _COLUMNS:
        col = _COLUMNS[spec.cf_key]
        if col == "client_ip" and target == REQUEST_FACTS_V2_TABLE:
            return REQUEST_FACTS_V2_CLIENT_IP_SQL
        return col
    key = _VIRTUAL_CSV_COLUMNS.get(spec.cf_key, spec.cf_key)
    if target == REQUEST_FACTS_V2_TABLE and (typed_expr := v2_typed_cf_string_expr(key)) is not None:
        return typed_expr
    lookup = f"custom_fields['{key}']"
    if key in _ROUNDED_INT_DIMENSIONS:
        return f"if(toFloat64OrNull({lookup}) IS NULL, '', toString(toInt64(round(toFloat64OrNull({lookup})))))"
    if key in _BOOLEAN_DIMENSIONS:
        return f"if(lower({lookup}) IN ('true', '1'), 'true', if(lower({lookup}) IN ('false', '0'), 'false', {lookup}))"
    return lookup


@dataclass(frozen=True)
class DimensionBreakdownSpec:
    """Specification for a Top-K custom-field breakdown with optional unique-IP and share metrics."""

    section: str
    cf_key: str
    key_alias: str
    kind_tag: str
    shaper: Callable[[Any, Any, int, int], dict[str, Any]] | None = None
    limit: int = 20
    include_uniq_ip: bool = True
    include_share_pct: bool = False
    tie_break_asc: bool = False
    include_non_empty_clause: bool = True

    def shape_row(self, key: Any, ip_count: Any, request_count: int, total_requests: int = 0) -> dict[str, Any]:
        if self.shaper is not None:
            return self.shaper(key, ip_count, request_count, total_requests)
        return _default_breakdown_shaper(self, key, ip_count, request_count, total_requests)


def build_standalone_breakdown_sql(
    spec: DimensionBreakdownSpec,
    *,
    is_real_ch: bool,
    table: str | None = None,
) -> str:
    """Build standalone ClickHouse SQL returning shaped breakdown rows."""
    target = request_facts_read_table() if table is None else table
    client_ip_expr = REQUEST_FACTS_V2_CLIENT_IP_SQL if target == REQUEST_FACTS_V2_TABLE else "client_ip"
    uniq_fn = "uniqCombined64" if is_real_ch else "uniqExact"
    ip_col = f"{uniq_fn}({client_ip_expr}) AS ip_count, " if spec.include_uniq_ip else ""
    order_clause = f"request_count DESC, {spec.key_alias} ASC" if spec.tie_break_asc else "request_count DESC"
    limit_sql = "" if spec.include_share_pct else f" LIMIT {spec.limit}"
    backing_csv = _VIRTUAL_CSV_COLUMNS.get(spec.cf_key)
    if backing_csv is not None:
        return (
            f"SELECT _csv_tok AS {spec.key_alias}, "
            f"{ip_col}count() AS request_count "
            f"FROM {target} "
            f"ARRAY JOIN arrayMap(x -> trimBoth(x), splitByChar(',', nullIf(custom_fields['{backing_csv}'], ''))) AS _csv_tok "
            f"WHERE __WHERE__ AND _csv_tok != '' "
            f"GROUP BY {spec.key_alias} ORDER BY {order_clause}{limit_sql}"
        )
    col_sql = _breakdown_sql_col(spec, table=target)
    empty_clause = f" AND {col_sql} != ''" if spec.include_non_empty_clause else ""
    return (
        f"SELECT {col_sql} AS {spec.key_alias}, "
        f"{ip_col}count() AS request_count "
        f"FROM {target} WHERE __WHERE__{empty_clause} "
        f"GROUP BY {spec.key_alias} ORDER BY {order_clause}{limit_sql}"
    )


def shape_standalone_breakdown_rows(
    spec: DimensionBreakdownSpec,
    rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Shape rows returned by :func:`build_standalone_breakdown_sql`."""
    total_requests = sum(int(r.get("request_count") or 0) for r in rows) if spec.include_share_pct else 0
    sliced = rows[: spec.limit]
    return [
        spec.shape_row(
            r[spec.key_alias],
            r.get("ip_count", 0),
            int(r.get("request_count") or 0),
            total_requests,
        )
        for r in sliced
    ]


def build_coalesced_breakdown_branch(
    spec: DimensionBreakdownSpec,
    *,
    pk_sample: str,
    include_v3_col: bool,
    table: str | None = None,
) -> str:
    """Build one ``(kind, k, v1, v2[, v3])`` branch for a coalesced ``UNION ALL`` security query."""
    target = request_facts_read_table() if table is None else table
    client_ip_expr = REQUEST_FACTS_V2_CLIENT_IP_SQL if target == REQUEST_FACTS_V2_TABLE else "client_ip"
    backing_csv = _VIRTUAL_CSV_COLUMNS.get(spec.cf_key)
    col_sql = "_csv_tok" if backing_csv is not None else _breakdown_sql_col(spec, table=target)
    array_join_clause = (
        f"ARRAY JOIN arrayMap(x -> trimBoth(x), splitByChar(',', nullIf(custom_fields['{backing_csv}'], ''))) AS _csv_tok "
        if backing_csv is not None
        else ""
    )
    empty_clause = (
        f" AND custom_fields['{backing_csv}'] != '' WHERE _csv_tok != ''"
        if backing_csv is not None
        else (f" AND {col_sql} != ''" if spec.include_non_empty_clause else "")
    )
    from_clause = f"FROM {target} {array_join_clause}PREWHERE __WHERE__{pk_sample}{empty_clause} "
    ip_expr = f"toUInt64(uniqCombined64({client_ip_expr}))" if spec.include_uniq_ip else "toUInt64(0)"
    order_clause = "v2 DESC, k ASC" if spec.tie_break_asc else "v2 DESC"
    if spec.include_share_pct:
        return (
            "SELECT kind, k, v1, v2, v3 FROM ("
            f"SELECT '{spec.kind_tag}' AS kind, k, v1, v2, toUInt64(sum(v2) OVER ()) AS v3 FROM ("
            f"SELECT {col_sql} AS k, {ip_expr} AS v1, toUInt64(count()) AS v2 "
            f"{from_clause}"
            "GROUP BY k"
            f") ORDER BY {order_clause} LIMIT {spec.limit})"
        )
    v3_select = ", toUInt64(0) AS v3" if include_v3_col else ""
    v3_col = ", v3" if include_v3_col else ""
    return (
        f"SELECT kind, k, v1, v2{v3_col} FROM ("
        f"SELECT '{spec.kind_tag}' AS kind, {col_sql} AS k, "
        f"{ip_expr} AS v1, toUInt64(count()) AS v2{v3_select} "
        f"{from_clause}"
        f"GROUP BY k ORDER BY {order_clause} LIMIT {spec.limit}"
        ")"
    )


def shape_coalesced_breakdown_rows(
    spec: DimensionBreakdownSpec,
    rows: Sequence[Mapping[str, Any]],
    *,
    stride: int,
) -> list[dict[str, Any]]:
    """Extract, scale by ``stride``, shape, and deterministically sort coalesced rows for ``spec``."""
    matched = [r for r in rows if str(r.get("kind") or "") == spec.kind_tag]
    total_reqs = max((int(r.get("v3") or 0) * stride for r in matched), default=0) if spec.include_share_pct else 0
    shaped = [spec.shape_row(r["k"], r["v1"], int(r["v2"]) * stride, total_reqs) for r in matched]
    if spec.tie_break_asc:
        shaped.sort(key=lambda x: (-x["request_count"], str(x.get(spec.key_alias) or "")))
    else:
        shaped.sort(key=lambda x: x["request_count"], reverse=True)
    return shaped
