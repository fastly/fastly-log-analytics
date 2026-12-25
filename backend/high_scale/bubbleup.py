from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from backend.core.catalog import VALID_NAME_RE, get_ip_pii_fields, get_session_pii_fields, get_virtual_csv_columns
from backend.core.clickhouse.constants import request_facts_read_table
from backend.core.request_context import RequestContext
from backend.core.share_db import (
    CMCD_SESSION_ALIAS_KEYS,
    EXTRA_IP_PII_KEYS,
    SAVED_VIEW_PII_FILTER_KEYS,
    _canon_pii_key,
    is_saved_view_pii_key,
    scrub_ip_text,
)
from backend.high_scale._common import (
    _UNSUPPORTED,
    _column,
    request_filter_clauses,
    visible_fact_clauses,
)
from backend.models.analytics.bubbleup import (
    BubbleUpDimension,
    BubbleUpDimensionValue,
    BubbleUpRequest,
    BubbleUpResponse,
)
from backend.repositories.utils.filters import normalize_filter_key
from backend.utils.auth import mask_ips_for
from backend.utils.error_utils import make_error

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_BASE_DIMS: tuple[str, ...] = (
    "status",
    "cache",
    "pop",
    "country",
    "asn",
    "method",
    "proto",
    "host",
    "resp_header_content_encoding",
    "url",
)
_PII_DIMS: tuple[str, ...] = ("client_ip", "edge_sid")
_PII_FILTER_KEYS: frozenset[str] = (
    SAVED_VIEW_PII_FILTER_KEYS
    | CMCD_SESSION_ALIAS_KEYS
    | EXTRA_IP_PII_KEYS
    | get_ip_pii_fields()
    | get_session_pii_fields()
    | frozenset({"origin_ip"})
)


def _to_ch_bound(value: str | int | None, *, fallback: datetime) -> datetime:
    if value is None:
        return fallback
    try:
        if isinstance(value, int):
            ts_s = value / 1000.0 if abs(value) > 10_000_000_000 else float(value)
            return datetime.fromtimestamp(ts_s, tz=UTC)
        text = str(value).strip()
        if not text:
            return fallback
        if text.isdigit():
            num = int(text)
            ts_s = num / 1000.0 if num > 10_000_000_000 else float(num)
            return datetime.fromtimestamp(ts_s, tz=UTC)
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("Invalid timestamp") from exc


def resolve_baseline_bounds(
    req: BubbleUpRequest,
    ctx: RequestContext,
    start_time: str | int | None,
    end_time: str | int | None,
    *,
    now: datetime | None = None,
) -> tuple[datetime, datetime, datetime, datetime]:
    """Resolve and analyst-clamp BubbleUp selection and baseline bounds."""
    anchor = now if now is not None else datetime.now(UTC)
    sel_start = _to_ch_bound(start_time, fallback=anchor - timedelta(hours=1))
    sel_end = _to_ch_bound(end_time, fallback=anchor)
    span = sel_end - sel_start if sel_end > sel_start else timedelta(hours=1)
    default_base_end = sel_start
    default_base_start = default_base_end - span
    base_start = _to_ch_bound(req.baseline_start_time, fallback=default_base_start)
    base_end = _to_ch_bound(req.baseline_end_time, fallback=default_base_end)
    if getattr(ctx, "analyst_session", None) is not None:
        clamp_fn = getattr(ctx, "clamp", None)
        if callable(clamp_fn):
            c_base_start, c_base_end = clamp_fn(base_start.isoformat(), base_end.isoformat())
        else:
            from backend.utils.remote_access import _time_bounds_from_params, clamp_or_400

            tb = getattr(ctx, "time_bounds", None)
            if tb is None:
                tb = _time_bounds_from_params(
                    getattr(ctx.analyst_session, "query_start_time", None),
                    getattr(ctx.analyst_session, "query_end_time", None),
                    getattr(ctx.analyst_session, "query_window_hours", None),
                )
            c_base_start, c_base_end = clamp_or_400(
                tb, base_start.isoformat(), base_end.isoformat(), analyst_session=ctx.analyst_session
            )
        base_start = _to_ch_bound(c_base_start, fallback=base_start)
        base_end = _to_ch_bound(c_base_end, fallback=base_end)
    return sel_start, sel_end, base_start, base_end


def _ensure_no_pii_filters(filters: Mapping[str, Any] | None) -> None:
    if not isinstance(filters, Mapping):
        return
    for raw_key in filters:
        if raw_key == "filter_mode":
            continue
        key_str = str(raw_key)
        col = normalize_filter_key(key_str)
        canon = _canon_pii_key(key_str)
        if col in _PII_FILTER_KEYS or canon in _PII_FILTER_KEYS or is_saved_view_pii_key(key_str):
            raise HTTPException(
                status_code=403,
                detail=make_error(
                    "pii_policy_violation",
                    "PII filter key not permitted when IP masking is active",
                    field=col,
                ),
            )


def bubbleup(
    service: HighScaleService,
    req: BubbleUpRequest,
    ctx: RequestContext,
    start_time: str | int | None,
    end_time: str | int | None,
    *,
    baseline_start_time: datetime | str | int | None = None,
    baseline_end_time: datetime | str | int | None = None,
) -> BubbleUpResponse:
    mask_ips = mask_ips_for(ctx.analyst_session)
    if mask_ips:
        _ensure_no_pii_filters(req.filters)

    if req.dimensions:
        dims = []
        for d in req.dimensions:
            if not isinstance(d, str) or d in _UNSUPPORTED:
                continue
            if mask_ips and (d in _PII_DIMS or d in _PII_FILTER_KEYS or is_saved_view_pii_key(d)):
                continue
            if d in _BASE_DIMS or d in _PII_DIMS or VALID_NAME_RE.fullmatch(d):
                dims.append(d)
    else:
        dims = [*_BASE_DIMS, *(() if mask_ips else _PII_DIMS)]
    if not dims:
        return BubbleUpResponse(dimensions=[])

    table = request_facts_read_table()
    clauses, params = request_filter_clauses(req.filters, service_id=service.service_id, table=table)
    params["service_id"] = service.service_id
    vis_clauses = visible_fact_clauses("request", service_id=service.service_id, table=table)
    eff_where = " AND ".join(vis_clauses + clauses) if clauses else " AND ".join(vis_clauses)

    now = datetime.now(UTC)
    if isinstance(baseline_start_time, datetime) and isinstance(baseline_end_time, datetime):
        sel_start = _to_ch_bound(start_time, fallback=now - timedelta(hours=1))
        sel_end = _to_ch_bound(end_time, fallback=now)
        base_start, base_end = baseline_start_time, baseline_end_time
    else:
        sel_start, sel_end, base_start, base_end = resolve_baseline_bounds(req, ctx, start_time, end_time, now=now)
    params["sel_start"] = sel_start
    params["sel_end"] = sel_end
    params["base_start"] = base_start
    params["base_end"] = base_end

    tot_query = f"""
    WITH
        (event_timestamp >= {{sel_start:DateTime64(3)}} AND event_timestamp < {{sel_end:DateTime64(3)}}) AS is_sel,
        (event_timestamp >= {{base_start:DateTime64(3)}} AND event_timestamp < {{base_end:DateTime64(3)}}) AS is_base
    SELECT
        sum(is_sel) AS sel_total,
        sum(is_base) AS base_total
    FROM {table}
    WHERE {eff_where} AND (is_sel OR is_base)
    """
    tot_rows = service.client.execute(tot_query, params)
    sel_total = int(tot_rows[0]["sel_total"]) if tot_rows else 0
    base_total = int(tot_rows[0]["base_total"]) if tot_rows else 0

    if sel_total == 0 and base_total == 0:
        return BubbleUpResponse(dimensions=[])

    has_virtual_csv = (
        any(d in virtual_csv_cols for d in dims) if (virtual_csv_cols := get_virtual_csv_columns()) else False
    )
    if has_virtual_csv:
        pair_arrays = []
        for d in dims:
            if d in virtual_csv_cols:
                bkey = virtual_csv_cols[d]
                cparam = f"dim_csv_{d}"
                params[cparam] = bkey
                pair_arrays.append(
                    f"arrayMap(x -> ('{d}', trimBoth(x)), "
                    f"arrayFilter(x -> trimBoth(x) != '', splitByChar(',', custom_fields[{{{cparam}:String}}])))"
                )
            else:
                col_expr = "splitByChar('?', url)[1]" if d == "url" else _column(d, params, f"dim_{d}", table=table)
                pair_arrays.append(f"[('{d}', toString({col_expr}))]")
        pairs_expr = f"arrayConcat({', '.join(pair_arrays)})"
    else:
        pairs = []
        for d in dims:
            col_expr = "splitByChar('?', url)[1]" if d == "url" else _column(d, params, f"dim_{d}", table=table)
            pairs.append(f"('{d}', toString({col_expr}))")
        pairs_expr = f"[{', '.join(pairs)}]"

    query = f"""
    WITH
        (event_timestamp >= {{sel_start:DateTime64(3)}} AND event_timestamp < {{sel_end:DateTime64(3)}}) AS is_sel,
        (event_timestamp >= {{base_start:DateTime64(3)}} AND event_timestamp < {{base_end:DateTime64(3)}}) AS is_base
    SELECT
        pair.1 AS dim,
        pair.2 AS val,
        sum(is_sel) AS c_sel,
        sum(is_base) AS c_base
    FROM {table} ARRAY JOIN {pairs_expr} AS pair
    WHERE {eff_where} AND (is_sel OR is_base) AND pair.2 != ''
    GROUP BY dim, val
    HAVING c_sel >= 5 OR c_base >= 5
    """

    rows = service.client.execute(query, params)

    dim_counts: dict[str, dict[str, list[int]]] = {}
    for r in rows:
        d = str(r["dim"])
        raw_val = str(r["val"])
        val = scrub_ip_text(raw_val) if mask_ips else raw_val
        counts = dim_counts.setdefault(d, {}).setdefault(val, [0, 0])
        counts[0] += int(r["c_sel"])
        counts[1] += int(r["c_base"])

    res_dims = []
    for d, counts_by_val in dim_counts.items():
        sel_vals = sum(1 for c_sel, _ in counts_by_val.values() if c_sel > 0)
        unique_ratio = sel_vals / sel_total if sel_total > 0 else 0.0

        parsed_vals = []
        divergence = 0.0

        for val, (c_sel, c_base) in counts_by_val.items():
            sel_share = c_sel / sel_total if sel_total > 0 else 0.0
            base_share = c_base / base_total if base_total > 0 else 0.0
            delta = abs(sel_share - base_share)
            lift = sel_share / max(base_share, 0.001)

            divergence += 0.5 * delta

            parsed_vals.append(
                BubbleUpDimensionValue(value=val, sel_share=sel_share, base_share=base_share, delta=delta, lift=lift)
            )

        if not parsed_vals:
            continue

        parsed_vals.sort(key=lambda x: x.delta, reverse=True)
        res_dims.append(
            BubbleUpDimension(dimension=d, divergence=divergence, unique_ratio=unique_ratio, values=parsed_vals[:50])
        )

    res_dims.sort(key=lambda x: (x.unique_ratio <= 0.90, x.divergence), reverse=True)
    return BubbleUpResponse(dimensions=res_dims)
