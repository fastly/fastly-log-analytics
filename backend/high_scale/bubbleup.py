from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException

from backend.core.catalog import (
    VALID_NAME_RE,
    get_hs_dimension_sources,
    get_ip_pii_fields,
    get_session_pii_fields,
    get_virtual_csv_columns,
)
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    ROLLUP_HOUR_DIMENSIONS,
    request_aggregates_read_table,
    request_facts_read_table,
)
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
    is_plain_request_dimension,
    is_real_clickhouse_client,
    request_filter_clauses,
    visible_fact_clauses,
    visible_publication_fence_sql,
)
from backend.high_scale.aggregate_query import (
    _hourly_edge_time_clause,
    can_use_hourly_rollup,
    hourly_rollup_params,
    hourly_rollup_sql,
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

_REQUEST_AGG_WEIGHT = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
_SAMPLE_PROB = "toFloat64OrNull(nullIf(custom_fields['sample_prob'], ''))"


def _request_weight_expr(table: str) -> str:
    prob = "`_cf_sample_prob`" if table == REQUEST_FACTS_V2_TABLE else _SAMPLE_PROB
    return f"ifNull(if(isNotNull({prob}) AND isFinite({prob}) AND {prob} > 0 AND {prob} <= 1, 1.0 / {prob}, 1.0), 1.0)"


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


def _split_minute_bounds(start: datetime, end: datetime) -> tuple[datetime, datetime, list[tuple[datetime, datetime]]]:
    s_utc = start.astimezone(UTC)
    e_utc = end.astimezone(UTC)
    s_floor = s_utc.replace(second=0, microsecond=0)
    int_start = s_floor if s_floor == s_utc else s_floor + timedelta(minutes=1)
    int_end = e_utc.replace(second=0, microsecond=0)
    edges = [(lo, hi) for lo, hi in ((s_utc, int_start), (int_end, e_utc)) if lo < hi]
    return int_start, int_end, edges


def _slice_pred(col: str, slices: list[tuple[datetime, datetime]], prefix: str, params: dict[str, Any]) -> str:
    parts: list[str] = []
    for idx, (lo, hi) in enumerate(slices):
        lk, hk = f"{prefix}_{idx}_s", f"{prefix}_{idx}_e"
        params[lk] = lo
        params[hk] = hi
        parts.append(f"({col} >= {{{lk}:DateTime64(3)}} AND {col} < {{{hk}:DateTime64(3)}})")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


def _bubbleup_rollup_dims(dims: list[str]) -> tuple[list[str], list[str]]:
    sources = get_hs_dimension_sources()
    virtual_csv = get_virtual_csv_columns() or {}
    rollup_dims: list[str] = []
    raw_dims: list[str] = []
    for d in dims:
        if (
            d in sources
            and d not in _PII_DIMS
            and d not in _PII_FILTER_KEYS
            and not is_saved_view_pii_key(d)
            and d not in virtual_csv
            and is_plain_request_dimension(d)
        ):
            rollup_dims.append(d)
        else:
            raw_dims.append(d)
    return rollup_dims, raw_dims


def _bubbleup_agg_leg_sql(
    client: Any,
    service_id: str,
    agg_table: str,
    agg_fence: str,
    *,
    dims: tuple[str, ...],
    sel_int: tuple[datetime, datetime] | None,
    base_int: tuple[datetime, datetime] | None,
    params: dict[str, Any],
    key_prefix: str,
) -> str:
    dim_placeholders: list[str] = []
    for idx, d in enumerate(dims):
        pk = f"{key_prefix}_d_{idx}"
        params[pk] = d
        dim_placeholders.append(f"{{{pk}:String}}")
    dim_pred = (
        f"dimension = {dim_placeholders[0]}"
        if len(dim_placeholders) == 1
        else f"dimension IN ({', '.join(dim_placeholders)})"
    )
    val_expr = "if(dimension = 'url', splitByChar('?', value)[1], value)"
    win_parts: list[str] = []
    sel_cond = "0"
    base_cond = "0"
    if sel_int is not None:
        slk, shk = f"{key_prefix}_sel_s", f"{key_prefix}_sel_e"
        params[slk], params[shk] = sel_int
        sel_cond = f"(bucket_start >= {{{slk}:DateTime64(3)}} AND bucket_start < {{{shk}:DateTime64(3)}})"
        win_parts.append(sel_cond)
    if base_int is not None:
        blk, bhk = f"{key_prefix}_base_s", f"{key_prefix}_base_e"
        params[blk], params[bhk] = base_int
        base_cond = f"(bucket_start >= {{{blk}:DateTime64(3)}} AND bucket_start < {{{bhk}:DateTime64(3)}})"
        win_parts.append(base_cond)
    win_pred = win_parts[0] if len(win_parts) == 1 else f"({' OR '.join(win_parts)})"

    can_hourly = bool(dims) and set(dims) <= set(ROLLUP_HOUR_DIMENSIONS)
    # Hourly rollup only matches hour-aligned bounds for both active windows.
    hourly_parts: list[tuple[str, datetime, datetime, datetime, datetime]] = []
    if can_hourly:
        for tag, bounds in (("sel", sel_int), ("base", base_int)):
            if bounds is None:
                continue
            hb = can_use_hourly_rollup(client, "request", bounds[0], bounds[1])
            if hb is None:
                can_hourly = False
                break
            hourly_parts.append((tag, bounds[0], bounds[1], hb[0], hb[1]))
    if can_hourly and hourly_parts:
        legs: list[str] = []
        for idx, (tag, w_s, w_e, h_s, h_e) in enumerate(hourly_parts):
            tag_params_h = hourly_rollup_params(h_s, h_e)
            hp_s, hp_e = f"{key_prefix}_{tag}_hs", f"{key_prefix}_{tag}_he"
            params[hp_s] = tag_params_h["h_start"]
            params[hp_e] = tag_params_h["h_end"]
            h_sql = (
                hourly_rollup_sql(
                    client,
                    service_id,
                    select=f"dimension, {val_expr} AS val, sum({_REQUEST_AGG_WEIGHT}) AS cnt",
                    where=dim_pred,
                    group_by="dimension, val",
                )
                .replace("{h_start:DateTime64(3)}", f"{{{hp_s}:DateTime64(3)}}")
                .replace("{h_end:DateTime64(3)}", f"{{{hp_e}:DateTime64(3)}}")
            )
            sel_col = "cnt" if tag == "sel" else "toFloat64(0)"
            base_col = "cnt" if tag == "base" else "toFloat64(0)"
            legs.append(f"SELECT dimension AS dim, val, {sel_col} AS c_sel, {base_col} AS c_base FROM ({h_sql})")
            edge = _hourly_edge_time_clause(w_s, w_e, h_s, h_e)
            if edge is not None:
                edge_sel = f"sum({_REQUEST_AGG_WEIGHT})" if tag == "sel" else "toFloat64(0)"
                edge_base = f"sum({_REQUEST_AGG_WEIGHT})" if tag == "base" else "toFloat64(0)"
                es_k, ee_k = f"{key_prefix}_{tag}_es", f"{key_prefix}_{tag}_ee"
                ehs_k, ehe_k = f"{key_prefix}_{tag}_ehs", f"{key_prefix}_{tag}_ehe"
                params[es_k], params[ee_k] = w_s, w_e
                params[ehs_k], params[ehe_k] = h_s, h_e
                edge_ren = (
                    edge.replace("{start:DateTime64(3)}", f"{{{es_k}:DateTime64(3)}}")
                    .replace("{end:DateTime64(3)}", f"{{{ee_k}:DateTime64(3)}}")
                    .replace("{h_start:DateTime64(3)}", f"{{{ehs_k}:DateTime64(3)}}")
                    .replace("{h_end:DateTime64(3)}", f"{{{ehe_k}:DateTime64(3)}}")
                )
                legs.append(
                    f"SELECT dimension AS dim, {val_expr} AS val, {edge_sel} AS c_sel, {edge_base} AS c_base "
                    f"FROM {agg_table} WHERE service_id={{service_id:String}} AND {dim_pred} "
                    f"AND {edge_ren} AND {agg_fence} GROUP BY dim, val"
                )
        return " UNION ALL ".join(legs)

    return (
        f"SELECT dimension AS dim, {val_expr} AS val, "
        f"sumIf({_REQUEST_AGG_WEIGHT}, {sel_cond}) AS c_sel, "
        f"sumIf({_REQUEST_AGG_WEIGHT}, {base_cond}) AS c_base "
        f"FROM {agg_table} "
        f"WHERE service_id={{service_id:String}} AND {dim_pred} AND {win_pred} AND {agg_fence} "
        "GROUP BY dim, val"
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

    use_rollup = is_real_clickhouse_client(service.client) and not clauses
    rollup_dims: list[str] = []
    raw_dims: list[str] = list(dims)
    sel_int: tuple[datetime, datetime] | None = None
    base_int: tuple[datetime, datetime] | None = None
    sel_edges: list[tuple[datetime, datetime]] = []
    base_edges: list[tuple[datetime, datetime]] = []
    if use_rollup:
        si, se, sel_edges = _split_minute_bounds(sel_start, sel_end)
        bi, be, base_edges = _split_minute_bounds(base_start, base_end)
        sel_int = (si, se) if si < se else None
        base_int = (bi, be) if bi < be else None
        if sel_int is None and base_int is None:
            use_rollup = False
        else:
            rollup_dims, raw_dims = _bubbleup_rollup_dims(dims)

    def _raw_dim_rows(
        target_dims: list[str], sel_pred: str, base_pred: str, *, having: bool = True
    ) -> list[dict[str, Any]]:
        if not target_dims:
            return []
        local_params = dict(params)
        has_virtual_csv = (
            any(d in virtual_csv_cols for d in target_dims)
            if (virtual_csv_cols := get_virtual_csv_columns())
            else False
        )
        if has_virtual_csv:
            pair_arrays = []
            for d in target_dims:
                if d in virtual_csv_cols:
                    bkey = virtual_csv_cols[d]
                    cparam = f"dim_csv_{d}"
                    local_params[cparam] = bkey
                    pair_arrays.append(
                        f"arrayMap(x -> ('{d}', trimBoth(x)), "
                        f"arrayFilter(x -> trimBoth(x) != '', splitByChar(',', custom_fields[{{{cparam}:String}}])))"
                    )
                else:
                    col_expr = (
                        "splitByChar('?', url)[1]" if d == "url" else _column(d, local_params, f"dim_{d}", table=table)
                    )
                    pair_arrays.append(f"[('{d}', toString({col_expr}))]")
            pairs_expr = f"arrayConcat({', '.join(pair_arrays)})"
        else:
            pairs = []
            for d in target_dims:
                col_expr = (
                    "splitByChar('?', url)[1]" if d == "url" else _column(d, local_params, f"dim_{d}", table=table)
                )
                pairs.append(f"('{d}', toString({col_expr}))")
            pairs_expr = f"[{', '.join(pairs)}]"
        having_sql = " HAVING c_sel >= 5 OR c_base >= 5" if having else ""
        weight_expr = _request_weight_expr(table)
        query = f"""
        WITH
            {sel_pred} AS is_sel,
            {base_pred} AS is_base,
            {weight_expr} AS _sample_weight
        SELECT
            pair.1 AS dim,
            pair.2 AS val,
            sumIf(_sample_weight, is_sel) AS c_sel,
            sumIf(_sample_weight, is_base) AS c_base
        FROM {table} ARRAY JOIN {pairs_expr} AS pair
        WHERE {eff_where} AND (is_sel OR is_base) AND pair.2 != ''
        GROUP BY dim, val{having_sql}
        """
        return list(service.client.execute(query, local_params) or [])

    if use_rollup:
        agg_table = request_aggregates_read_table()
        agg_fence = visible_publication_fence_sql(
            "request_aggregate", client=service.client, service_id=service.service_id
        )
        tot_params: dict[str, Any] = {"service_id": service.service_id}
        tot_leg = _bubbleup_agg_leg_sql(
            service.client,
            service.service_id,
            agg_table,
            agg_fence,
            dims=("cache",),
            sel_int=sel_int,
            base_int=base_int,
            params=tot_params,
            key_prefix="tot",
        )
        tot_rows = service.client.execute(
            f"SELECT sum(c_sel) AS sel_total, sum(c_base) AS base_total FROM ({tot_leg})",
            tot_params,
        )
        sel_total = float(tot_rows[0]["sel_total"] or 0.0) if tot_rows else 0.0
        base_total = float(tot_rows[0]["base_total"] or 0.0) if tot_rows else 0.0
        edge_sel_pred = _slice_pred("event_timestamp", sel_edges, "tsel", params) if sel_edges else "0"
        edge_base_pred = _slice_pred("event_timestamp", base_edges, "tbase", params) if base_edges else "0"
        if sel_edges or base_edges:
            weight_expr = _request_weight_expr(table)
            edge_tot_rows = service.client.execute(
                f"SELECT sumIf({weight_expr}, {edge_sel_pred}) AS sel_total, "
                f"sumIf({weight_expr}, {edge_base_pred}) AS base_total "
                f"FROM {table} WHERE {eff_where} AND ({edge_sel_pred} OR {edge_base_pred})",
                params,
            )
            if edge_tot_rows:
                sel_total += float(edge_tot_rows[0]["sel_total"] or 0.0)
                base_total += float(edge_tot_rows[0]["base_total"] or 0.0)
        if sel_total == 0 and base_total == 0:
            return BubbleUpResponse(dimensions=[])

        rows: list[dict[str, Any]] = []
        if rollup_dims:
            hourly_r = [d for d in rollup_dims if d in ROLLUP_HOUR_DIMENSIONS]
            minute_r = [d for d in rollup_dims if d not in ROLLUP_HOUR_DIMENSIONS]
            merged_counts: dict[tuple[str, str], list[float]] = {}
            for prefix, group_dims in (("rh", hourly_r), ("rm", minute_r)):
                if not group_dims:
                    continue
                r_params: dict[str, Any] = {"service_id": service.service_id}
                r_leg = _bubbleup_agg_leg_sql(
                    service.client,
                    service.service_id,
                    agg_table,
                    agg_fence,
                    dims=tuple(group_dims),
                    sel_int=sel_int,
                    base_int=base_int,
                    params=r_params,
                    key_prefix=prefix,
                )
                r_rows = service.client.execute(
                    "SELECT dim, val, sum(c_sel) AS c_sel, sum(c_base) AS c_base "
                    f"FROM ({r_leg}) WHERE val != '' GROUP BY dim, val",
                    r_params,
                )
                for r in r_rows or []:
                    acc = merged_counts.setdefault((str(r["dim"]), str(r["val"])), [0.0, 0.0])
                    acc[0] += float(r["c_sel"] or 0.0)
                    acc[1] += float(r["c_base"] or 0.0)
            if sel_edges or base_edges:
                edge_sel_d = _slice_pred("event_timestamp", sel_edges, "dsel", params) if sel_edges else "0"
                edge_base_d = _slice_pred("event_timestamp", base_edges, "dbase", params) if base_edges else "0"
                for r in _raw_dim_rows(rollup_dims, edge_sel_d, edge_base_d, having=False):
                    acc = merged_counts.setdefault((str(r["dim"]), str(r["val"])), [0.0, 0.0])
                    acc[0] += float(r["c_sel"] or 0.0)
                    acc[1] += float(r["c_base"] or 0.0)
            for (d_key, v_key), (cs, cb) in merged_counts.items():
                if cs >= 5 or cb >= 5:
                    rows.append({"dim": d_key, "val": v_key, "c_sel": cs, "c_base": cb})
        if raw_dims:
            full_sel_pred = (
                "(event_timestamp >= {sel_start:DateTime64(3)} AND event_timestamp < {sel_end:DateTime64(3)})"
            )
            full_base_pred = (
                "(event_timestamp >= {base_start:DateTime64(3)} AND event_timestamp < {base_end:DateTime64(3)})"
            )
            rows.extend(_raw_dim_rows(raw_dims, full_sel_pred, full_base_pred, having=True))
    else:
        full_sel_pred = "(event_timestamp >= {sel_start:DateTime64(3)} AND event_timestamp < {sel_end:DateTime64(3)})"
        full_base_pred = (
            "(event_timestamp >= {base_start:DateTime64(3)} AND event_timestamp < {base_end:DateTime64(3)})"
        )
        weight_expr = _request_weight_expr(table)
        tot_query = f"""
        WITH
            {full_sel_pred} AS is_sel,
            {full_base_pred} AS is_base,
            {weight_expr} AS _sample_weight
        SELECT
            sumIf(_sample_weight, is_sel) AS sel_total,
            sumIf(_sample_weight, is_base) AS base_total
        FROM {table}
        WHERE {eff_where} AND (is_sel OR is_base)
        """
        tot_rows = service.client.execute(tot_query, params)
        sel_total = float(tot_rows[0]["sel_total"] or 0.0) if tot_rows else 0.0
        base_total = float(tot_rows[0]["base_total"] or 0.0) if tot_rows else 0.0

        if sel_total == 0 and base_total == 0:
            return BubbleUpResponse(dimensions=[])

        rows = _raw_dim_rows(dims, full_sel_pred, full_base_pred, having=True)

    dim_counts: dict[str, dict[str, list[float]]] = {}
    for r in rows:
        d = str(r["dim"])
        raw_val = str(r["val"])
        val = scrub_ip_text(raw_val) if mask_ips else raw_val
        counts = dim_counts.setdefault(d, {}).setdefault(val, [0.0, 0.0])
        counts[0] += float(r["c_sel"])
        counts[1] += float(r["c_base"])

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
