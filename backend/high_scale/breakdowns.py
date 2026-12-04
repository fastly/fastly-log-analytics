"""Declarative Top-K dimension breakdown SQL builders for High-Scale ClickHouse readers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class DimensionBreakdownSpec:
    """Specification for a Top-K custom-field breakdown with optional unique-IP and share metrics."""

    section: str
    cf_key: str
    key_alias: str
    kind_tag: str
    shaper: Callable[[Any, Any, int, int], dict[str, Any]]
    limit: int = 20
    include_uniq_ip: bool = True
    include_share_pct: bool = False
    tie_break_asc: bool = False
    include_non_empty_clause: bool = True


def build_standalone_breakdown_sql(
    spec: DimensionBreakdownSpec,
    *,
    is_real_ch: bool,
) -> str:
    """Build standalone ClickHouse SQL returning shaped breakdown rows."""
    uniq_fn = "uniqCombined64" if is_real_ch else "uniqExact"
    ip_col = f"{uniq_fn}(client_ip) AS ip_count, " if spec.include_uniq_ip else ""
    order_clause = f"request_count DESC, {spec.key_alias} ASC" if spec.tie_break_asc else "request_count DESC"
    limit_sql = "" if spec.include_share_pct else f" LIMIT {spec.limit}"
    empty_clause = f" AND custom_fields['{spec.cf_key}'] != ''" if spec.include_non_empty_clause else ""
    return (
        f"SELECT custom_fields['{spec.cf_key}'] AS {spec.key_alias}, "
        f"{ip_col}count() AS request_count "
        f"FROM request_facts WHERE __WHERE__{empty_clause} "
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
        spec.shaper(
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
) -> str:
    """Build one ``(kind, k, v1, v2[, v3])`` branch for a coalesced ``UNION ALL`` security query."""
    empty_clause = f" AND custom_fields['{spec.cf_key}'] != ''" if spec.include_non_empty_clause else ""
    ip_expr = "toUInt64(uniqCombined64(client_ip))" if spec.include_uniq_ip else "toUInt64(0)"
    order_clause = "v2 DESC, k ASC" if spec.tie_break_asc else "v2 DESC"
    if spec.include_share_pct:
        return (
            "SELECT kind, k, v1, v2, v3 FROM ("
            f"SELECT '{spec.kind_tag}' AS kind, k, v1, v2, toUInt64(sum(v2) OVER ()) AS v3 FROM ("
            f"SELECT custom_fields['{spec.cf_key}'] AS k, {ip_expr} AS v1, toUInt64(count()) AS v2 "
            f"FROM request_facts PREWHERE __WHERE__{pk_sample}{empty_clause} "
            "GROUP BY k"
            f") ORDER BY {order_clause} LIMIT {spec.limit})"
        )
    v3_select = ", toUInt64(0) AS v3" if include_v3_col else ""
    v3_col = ", v3" if include_v3_col else ""
    return (
        f"SELECT kind, k, v1, v2{v3_col} FROM ("
        f"SELECT '{spec.kind_tag}' AS kind, custom_fields['{spec.cf_key}'] AS k, "
        f"{ip_expr} AS v1, toUInt64(count()) AS v2{v3_select} "
        f"FROM request_facts PREWHERE __WHERE__{pk_sample}{empty_clause} "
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
    shaped = [spec.shaper(r["k"], r["v1"], int(r["v2"]) * stride, total_reqs) for r in matched]
    if spec.tie_break_asc:
        shaped.sort(key=lambda x: (-x["request_count"], str(x.get(spec.key_alias) or "")))
    else:
        shaped.sort(key=lambda x: x["request_count"], reverse=True)
    return shaped
