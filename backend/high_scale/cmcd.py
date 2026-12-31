"""High-scale CMCD projection and aggregate queries."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from backend.core.clickhouse.client import MATERIALIZED_CMCD_COLS
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    cmcd_rollup_read_enabled,
    request_facts_read_table,
)
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    is_live_clickhouse_client,
    normalize_cache_bound,
    parse_time_window,
    range_value,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale.archive import build_cmcd_projection_key
from backend.high_scale.origin import _sample_weight_expr
from backend.high_scale.value_rollup import _LN_600K
from backend.models.analytics import CmcdRequest
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    bucket_time_to_minute,
    client_cache_token,
    digest_cache_key,
    serialize_filters_for_key,
)
from backend.repositories.utils.response_shaping import (
    CMCD_TS_DEFAULTS,
    clamp_bucket_seconds,
    empty_cmcd_aggregates,
    enrich_asn_rows,
    opt_float,
    pad_timeseries_buckets,
)
from backend.utils.bounded_cache import CacheRegistry

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService


def project_cmcd(request_event: Mapping[str, Any]) -> dict[str, Any] | None:
    raw_fields = request_event.get("cmcd")
    if raw_fields is None:
        return None
    if not isinstance(raw_fields, Mapping):
        raise ValueError("CMCD fields must be a mapping")
    if not any(v not in (None, "") for v in raw_fields.values()):
        return None
    request_event_id = request_event.get("event_id")
    if not isinstance(request_event_id, str) or not request_event_id:
        raise ValueError("CMCD projection requires request_event_id")
    service_id = request_event.get("service_id")
    if not isinstance(service_id, str) or not service_id:
        raise ValueError("CMCD projection requires service_id")
    projection = {
        "projection_key": build_cmcd_projection_key({"request_event_id": request_event_id}),
        "request_event_id": request_event_id,
        "service_id": service_id,
        "timestamp": request_event.get("timestamp"),
        "cmcd_version": request_event.get("cmcd_version"),
        "sid": raw_fields.get("sid") or raw_fields.get("cmcd_sid") or "",
        "country": _country(request_event.get("country")),
        "asn": _asn(request_event.get("asn")),
        "fields": dict(raw_fields),
    }
    return projection


def _country(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _asn(value: object) -> int | None:
    """A positive AS number, or None: the analytics group by ASN, never by a malformed label."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip()) or None
    return None


_HS_CMCD_CACHE_TTL = float(os.getenv("HS_CMCD_CACHE_TTL_SECONDS", "60"))
_memo = ResponseMemo(ttl=_HS_CMCD_CACHE_TTL, maxsize=128, prewarmer=False, invalidate_on_ingest=False)
CacheRegistry.register("hs_cmcd_aggregates_memo", _memo.cache)
_DEFAULT_WINDOW = timedelta(days=1)
_BUCKET_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_DURATION_BUCKETS = {1: "<30s", 2: "30s–2m", 3: "2–5m", 4: "5–10m", 5: "10–30m", 6: "30m–1h", 7: ">1h"}
_BITRATE_LADDER_TIERS = {
    1: "< 1 Mbps (SD)",
    2: "1–2.5 Mbps (720p)",
    3: "2.5–5 Mbps (1080p)",
    4: "5–10 Mbps (1440p)",
    5: "10+ Mbps (4K)",
}
_FILTER_COLUMNS = {"country": "country", "asn": "asn"}
_DIRECT_PREWHERE_FILTER_COLUMNS = frozenset({"country", "asn"})
_EVENT_COL_EXPRS: dict[str, str] = {
    "ts": "event_timestamp AS ts",
    "sid": "cmcd['sid'] AS sid",
    "sid_missing": "cmcd['sid'] = '' AS sid_missing",
    "sid_h": "cityHash64(cmcd['sid']) AS sid_h",
    "cid": "cmcd['cid'] AS cid",
    "ot": "cmcd['ot'] AS ot",
    "sf": "cmcd['sf'] AS sf",
    "st": "cmcd['st'] AS st",
    "country": "country",
    "bl": "toFloat64OrNull(cmcd['bl']) AS bl",
    "br": "toFloat64OrNull(cmcd['br']) AS br",
    "mtp": "toFloat64OrNull(cmcd['mtp']) AS mtp",
    "tb": "toFloat64OrNull(cmcd['tb']) AS tb",
    "bs": "if(cmcd['bs'] = '', NULL, cmcd['bs'] IN ('true', '1', 'True', 'TRUE')) AS bs",
    "su": "if(cmcd['su'] = '', NULL, cmcd['su'] IN ('true', '1', 'True', 'TRUE')) AS su",
}
_MAT_EVENT_COL_EXPRS: dict[str, str] = {
    "ts": "event_timestamp AS ts",
    "sid": "_cmcd_sid AS sid",
    "sid_missing": "_cmcd_sid = '' AS sid_missing",
    "sid_h": "_cmcd_sid_h AS sid_h",
    "cid": "_cmcd_cid AS cid",
    "ot": "_cmcd_ot AS ot",
    "sf": "_cmcd_sf AS sf",
    "st": "_cmcd_st AS st",
    "country": "country",
    "bl": "_cmcd_bl AS bl",
    "br": "_cmcd_br AS br",
    "mtp": "_cmcd_mtp AS mtp",
    "tb": "_cmcd_tb AS tb",
    "bs": "_cmcd_bs AS bs",
    "su": "_cmcd_su AS su",
}


def _use_materialized_cmcd_cols(client: Any, from_table: str) -> bool:
    if from_table != "cmcd_projection_facts":
        return False
    probe = getattr(client, "ready_materialized_cmcd_cols", None)
    if not callable(probe):
        return False
    ready = probe()
    return isinstance(ready, frozenset) and ready >= MATERIALIZED_CMCD_COLS


_is_live_clickhouse_client = is_live_clickhouse_client


_SPARSE_SAMPLED_SESSIONS_FLOOR = 10
_SPARSE_SAMPLED_PEAK_VIEWERS_FLOOR = 5


def _cmcd_sample_stride(span_s: float) -> int:
    if span_s >= 1_728_000:
        return 20
    if span_s >= 1209600:
        return 10
    if span_s >= 604800:
        return 8
    if span_s >= 86400:
        return 4
    return 1


def _scale_count(value: Any, stride: int) -> int:
    raw = int(value or 0)
    return int(round(raw * stride)) if stride > 1 else raw


def _format_bucket_ts(epoch_s: Any) -> str:
    return datetime.fromtimestamp(int(epoch_s), UTC).strftime(_BUCKET_FORMAT)


_CMCD_SAMPLE_WEIGHT_SQL = (
    "ifNull(if(isFinite(sample_prob) AND sample_prob > 0 AND sample_prob <= 1, 1.0 / sample_prob, 1.0), 1.0)"
)


def _cmcd_hist_slot_sql(val_expr: str) -> str:
    nonnull = f"ifNull({val_expr}, -1.0)"
    pos_finite = f"(isFinite({nonnull}) AND {nonnull} > 0)"
    return (
        f"toUInt16(if({pos_finite}, "
        f"least(2047, greatest(1, toInt64(floor((log(if({pos_finite}, {nonnull}, 100.0) / 100.0) "
        f"/ {_LN_600K!r}) * 672.0)) + 256)), 0))"
    )


def _events_sql(
    cols: Iterable[str],
    *,
    from_table: str,
    asn_expr: str,
    prewhere_clause: str,
    where: str,
    use_mat: bool = False,
    extra_exprs: Mapping[str, str] | None = None,
) -> str:
    sample_w_expr = (
        f"{_sample_weight_expr(from_table)} AS sample_w"
        if from_table != "cmcd_projection_facts"
        else f"{_CMCD_SAMPLE_WEIGHT_SQL} AS sample_w"
    )
    exprs = {
        **(_MAT_EVENT_COL_EXPRS if use_mat else _EVENT_COL_EXPRS),
        "sample_w": sample_w_expr,
        **(extra_exprs or {}),
    }
    proj = ",\n           ".join(asn_expr if col == "asn" else exprs[col] for col in cols)
    return f"\n    SELECT {proj}\n    FROM {from_table}{prewhere_clause}\n    WHERE {where}\n"


_EVENTS_BASE = """
    SELECT event_timestamp AS ts,
           cmcd['sid'] AS sid,
           cmcd['cid'] AS cid,
           cmcd['ot'] AS ot,
           cmcd['sf'] AS sf,
           cmcd['st'] AS st,
           country,
           {asn_expr},
           toFloat64OrNull(cmcd['bl']) AS bl,
           toFloat64OrNull(cmcd['br']) AS br,
           toFloat64OrNull(cmcd['mtp']) AS mtp,
           toFloat64OrNull(cmcd['tb']) AS tb,
           if(cmcd['bs'] = '', NULL, cmcd['bs'] IN ('true', '1', 'True', 'TRUE')) AS bs,
           if(cmcd['su'] = '', NULL, cmcd['su'] IN ('true', '1', 'True', 'TRUE')) AS su
    FROM {from_table}{prewhere_clause}
    WHERE {where}
"""
_EVENTS_SELECT = _EVENTS_BASE.replace("{prewhere_clause}", "")
_EVENTS = _EVENTS_SELECT.replace("{from_table}", "cmcd_projection_facts").replace("{asn_expr}", "asn")
_BUCKET = "formatDateTime(toStartOfInterval({column}, INTERVAL {{bucket_seconds:UInt32}} SECOND), '%Y-%m-%dT%H:%i:%SZ', 'UTC')"
_VIDEO = "ot = 'v'"


def _asn_names(service_id: str, asns: list[int]) -> dict[int, str]:
    from backend.core import fos_client as _db

    return _db.get_asn_names(service_id, asns)


def _spec(config: Any) -> tuple[str, list[Any]]:
    if isinstance(config, Mapping):
        return str(config.get("mode", "include")), list(config.get("values") or [])
    return str(getattr(config, "mode", "include")), list(getattr(config, "values", None) or [])


def _request_asn_expr(table: str) -> str:
    if table == REQUEST_FACTS_V2_TABLE:
        return "toInt32(`_cf_asn`)"
    return "toInt32OrNull(nullIf(custom_fields['asn'], ''))"


def _filter_clauses(
    filters: Mapping[str, Any],
    *,
    service_id: str | None = None,
    table: str | None = None,
) -> tuple[list[str], list[str], dict[str, Any], bool]:
    from backend.repositories.utils.filters import iter_filter_specs

    prewhere_clauses: list[str] = []
    where_clauses: list[str] = []
    params: dict[str, Any] = {}
    request_filters: dict[str, list[Any]] = {}
    direct_filters: list[tuple[int, str, str, list[Any]]] = []
    flattened = [
        (name, spec) for name, config in filters.items() if name != "filter_mode" for spec in iter_filter_specs(config)
    ]
    for i, (name, spec) in enumerate(flattened):
        mode, values = _spec(spec)
        if not values:
            continue
        if name not in _FILTER_COLUMNS:
            request_filters.setdefault(name, []).append(spec)
            continue
        direct_filters.append((i, name, mode, values))

    use_request_facts = bool(request_filters)
    req_table = (request_facts_read_table() if table is None else table) if use_request_facts else ""
    if use_request_facts:
        from ._common import request_filter_clauses

        req_clauses, req_params = request_filter_clauses(
            request_filters, prefix="cmcd_req_flt", service_id=service_id, table=req_table
        )
        params.update(req_params)
        where_clauses.extend(req_clauses)

    asn_expr = _request_asn_expr(req_table) if use_request_facts else "asn"
    for i, name, mode, values in direct_filters:
        keys: list[str] = []
        for j, value in enumerate(values):
            param = f"flt_{i}_{j}"
            if name == "asn":
                if not str(value).strip().isdigit():
                    raise ValueError("asn filter values must be numeric AS numbers")
                params[param] = int(str(value).strip())
                keys.append(f"{{{param}:UInt32}}")
            else:
                params[param] = str(value)
                keys.append(f"{{{param}:String}}")
        operator = "NOT IN" if mode == "exclude" else "IN"
        col = asn_expr if name == "asn" else _FILTER_COLUMNS[name]
        clause = f"{col} {operator} ({', '.join(keys)})"
        if not use_request_facts or name == "country":
            prewhere_clauses.append(clause)
        else:
            where_clauses.append(clause)
    return prewhere_clauses, where_clauses, params, use_request_facts


def _cmcd_scope(
    service: HighScaleService,
    req: CmcdRequest,
    start: datetime,
    end: datetime,
    *,
    live_ch: bool = False,
    sample_stride: int = 1,
) -> tuple[str, str, str, str, dict[str, Any]]:
    req_table = request_facts_read_table()
    prewhere_filters, where_filters, filter_params, use_request_facts = _filter_clauses(
        req.filters or {}, service_id=service.service_id, table=req_table
    )
    domain = "request" if use_request_facts else "cmcd"
    from_table = req_table if use_request_facts else "cmcd_projection_facts"
    asn_expr = f"{_request_asn_expr(from_table)} AS asn" if use_request_facts else "asn"
    batch_clause = visible_rollup_publication_fence_sql(domain)
    prewhere_parts = [
        "service_id={service_id:String}",
        *([] if from_table == REQUEST_FACTS_V2_TABLE else ["publication_state='visible'"]),
        "event_timestamp >= {start:DateTime64(3)}",
        "event_timestamp < {end:DateTime64(3)}",
        *prewhere_filters,
    ]
    use_mat = _use_materialized_cmcd_cols(service.client, from_table)
    cmcd_clause = (
        "_cmcd_has_event = 1"
        if use_mat
        else "(cmcd['sid'] != '' OR mapContains(cmcd, 'br') OR mapContains(cmcd, 'bl') OR mapContains(cmcd, 'ot'))"
    )
    # Always include SID-less events in the probe; their presence invalidates session-hash sampling.
    sample_clause = (
        (
            f"(_cmcd_sid = '' OR _cmcd_sid_h % {int(sample_stride)} = 0)"
            if use_mat
            else f"(cmcd['sid'] = '' OR cityHash64(cmcd['sid']) % {int(sample_stride)} = 0)"
        )
        if sample_stride > 1
        else ""
    )
    if use_request_facts:
        prewhere = " AND ".join(prewhere_parts)
        clauses = [
            batch_clause,
            cmcd_clause,
            *([sample_clause] if sample_clause else []),
            *where_filters,
        ]
    else:
        if live_ch:
            prewhere_parts.append(cmcd_clause)
            if sample_clause:
                prewhere_parts.append(sample_clause)
            clauses = [batch_clause, *where_filters]
        else:
            clauses = [batch_clause, cmcd_clause, *([sample_clause] if sample_clause else []), *where_filters]
        prewhere = " AND ".join(prewhere_parts)
    params = {
        "service_id": service.service_id,
        "start": start,
        "end": end,
        "bucket_seconds": int(req.bucket_seconds),
        "top_n": int(req.top_n),
        **filter_params,
    }
    return from_table, asn_expr, prewhere, " AND ".join(clauses), params


def _round(value: Any) -> float | None:
    return opt_float(value, 2)


def _pad(
    start: datetime, end: datetime, bucket_seconds: int, rows: dict[str, dict[str, Any]], default: dict[str, Any]
) -> list[dict[str, Any]]:
    return pad_timeseries_buckets(
        start,
        end,
        bucket_seconds,
        rows,
        default,
        bucket_fmt=_BUCKET_FORMAT,
        end_inclusive=False,
    )


def _sessions_ts(rows: Iterable[dict[str, Any]], new_sessions: Mapping[str, int]) -> dict[str, dict[str, Any]]:
    return {
        str(row["bucket"]): {
            "concurrent_sessions": int(row["concurrent_sessions"] or 0),
            "rebuffer_session_pct": _round(row.get("rebuffer_session_pct")),
            "new_sessions": new_sessions.get(str(row["bucket"]), 0),
        }
        for row in rows
    }


def _cmcd_cache_bound(value: str | datetime | None) -> str | None:
    """Floor a CMCD window bound to the UTC minute so warm reloads within the same minute hit cache."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value.astimezone(UTC) if value.tzinfo is not None else value
        return dt.strftime("%Y-%m-%dT%H:%M")
    stripped = str(value).strip()
    if not stripped:
        return None
    try:
        parsed = range_value(stripped)
        if parsed is not None:
            dt = parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed
            return dt.strftime("%Y-%m-%dT%H:%M")
    except (ValueError, TypeError):
        pass
    return bucket_time_to_minute(normalize_cache_bound(stripped))


def _cmcd_cache_bounds(
    start_time: str | datetime | None,
    end_time: str | datetime | None,
) -> tuple[str | None, str | None]:
    """Bucket >= 1 minute windows to the UTC minute; preserve exact bounds for sub-minute windows."""
    try:
        start_dt = range_value(start_time)
        end_dt = range_value(end_time)
    except (ValueError, TypeError):
        return normalize_cache_bound(start_time), normalize_cache_bound(end_time)
    if start_dt is not None and end_dt is not None:
        s_utc = start_dt.astimezone(UTC) if start_dt.tzinfo is not None else start_dt.replace(tzinfo=UTC)
        e_utc = end_dt.astimezone(UTC) if end_dt.tzinfo is not None else end_dt.replace(tzinfo=UTC)
        if abs((e_utc - s_utc).total_seconds()) < 60:
            return normalize_cache_bound(start_time), normalize_cache_bound(end_time)
    return _cmcd_cache_bound(start_time), _cmcd_cache_bound(end_time)


def cmcd_aggregates(
    service: HighScaleService,
    req: CmcdRequest,
    start_time: str | None,
    end_time: str | None,
    sections: set[Any] | None,
    mask_ips: bool,
) -> dict[str, Any]:
    """Return the standard CMCD response shape; ``mask_ips`` is moot because no section emits an IP."""
    start_dt, end_dt = parse_time_window(start_time, end_time, _DEFAULT_WINDOW, utc=True)
    eff_bs = clamp_bucket_seconds(int(req.bucket_seconds), start_dt, end_dt, max_buckets=8640)
    if eff_bs != int(req.bucket_seconds):
        req = req.model_copy(update={"bucket_seconds": eff_bs})
    cache_start, cache_end = _cmcd_cache_bounds(start_time, end_time)
    digest = digest_cache_key(
        {
            "ep": "hs_cmcd_aggregates",
            "cid": client_cache_token(service.client),
            "s": cache_start,
            "e": cache_end,
            "b": int(req.bucket_seconds),
            "n": int(req.top_n),
            "sec": sorted(str(s) for s in sections) if sections else None,
            "m": bool(mask_ips),
            "f": serialize_filters_for_key(req.filters or {}),
            "rt": request_facts_read_table(),
            "cr": bool(cmcd_rollup_read_enabled()),
        },
        {"name": service.service_id, "service_id": service.service_id},
    )
    memo_key = f"{service.service_id}:{digest}"

    def _compute() -> dict[str, Any]:
        return _cmcd_aggregates_compute(service, req, start_time, end_time, sections, mask_ips)

    if _HS_CMCD_CACHE_TTL > 0:
        return _memo.get_or_build(memo_key, "hs_cmcd_agg", _compute, strip=("section_timings",))
    return _memo.result(_compute(), state="bypass")


def _fetch_raw_top_content(
    service: HighScaleService,
    req: CmcdRequest,
    start: datetime,
    end: datetime,
    *,
    live_ch: bool,
    has_video_filter: bool,
) -> list[dict[str, Any]]:
    from_table, asn_expr, prewhere, where, params = _cmcd_scope(
        service, req, start, end, live_ch=live_ch, sample_stride=1
    )
    use_mat = _use_materialized_cmcd_cols(service.client, from_table)
    prewhere_clause = f"\n    PREWHERE {prewhere}" if prewhere else ""
    cols = (
        ("sid_h", "ot", "cid", "br", "bl", "sample_w") if has_video_filter else ("sid_h", "cid", "br", "bl", "sample_w")
    )
    events_sql = _events_sql(
        cols,
        from_table=from_table,
        asn_expr=asn_expr,
        prewhere_clause=prewhere_clause,
        where=where,
        use_mat=use_mat,
    )
    if has_video_filter:
        br_inner = (
            f"sumIf(br * sample_w, {_VIDEO} AND br IS NOT NULL) AS sum_br, "
            f"sumIf(sample_w, {_VIDEO} AND br IS NOT NULL) AS br_reqs"
        )
        bl_inner = (
            f"sumIf(bl * sample_w, {_VIDEO} AND bl IS NOT NULL) AS sum_bl, "
            f"sumIf(sample_w, {_VIDEO} AND bl IS NOT NULL) AS bl_reqs"
        )
        br_outer = "toNullable(sum(sum_br) / nullIf(sum(br_reqs), 0)) AS avg_br"
        bl_outer = "toNullable(sum(sum_bl) / nullIf(sum(bl_reqs), 0)) AS avg_bl"
        br_key, bl_key = "avg_br", "avg_bl"
    else:
        br_inner = "sumIf(br * sample_w, br IS NOT NULL) AS sum_br_all, sumIf(sample_w, br IS NOT NULL) AS br_reqs_all"
        bl_inner = "sumIf(bl * sample_w, bl IS NOT NULL) AS sum_bl_all, sumIf(sample_w, bl IS NOT NULL) AS bl_reqs_all"
        br_outer = "toNullable(sum(sum_br_all) / nullIf(sum(br_reqs_all), 0)) AS avg_br_all"
        bl_outer = "toNullable(sum(sum_bl_all) / nullIf(sum(bl_reqs_all), 0)) AS avg_bl_all"
        br_key, bl_key = "avg_br_all", "avg_bl_all"
    sql = (
        "/* cmcd:top_content_raw */ SELECT cid AS k, toUInt64(count()) AS session_count, "
        f"{br_outer}, {bl_outer} FROM ("
        f"SELECT cid, sid_h, {br_inner}, {bl_inner} "
        f"FROM ({events_sql}) WHERE cid != '' GROUP BY cid, sid_h"
        ") GROUP BY cid ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
    )
    rows = sorted(
        service.client.execute(sql, params),
        key=lambda r: (-int(r["session_count"]), str(r["k"])),
    )
    return [
        {
            "content_id": row["k"],
            "session_count": None,
            "rebuffer_rate": None,
            "avg_bitrate": _round(row.get(br_key)),
            "avg_buffer_length": _round(row.get(bl_key)),
        }
        for row in rows
    ]


def _raw_span_scope(
    service: HighScaleService,
    req: CmcdRequest,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
    pred_sql: str | None = None,
) -> tuple[str, str, str, str, dict[str, Any], bool]:
    from backend.high_scale.cmcd_rollup import _span_pred_sql

    span_start = min(lo for lo, _ in spans)
    span_end = max(hi for _, hi in spans)
    from_table, asn_expr, prewhere, where, params = _cmcd_scope(
        service, req, span_start, span_end, live_ch=live_ch, sample_stride=1
    )
    use_mat = _use_materialized_cmcd_cols(service.client, from_table)
    span_pred = pred_sql if pred_sql is not None else _span_pred_sql("event_timestamp", spans, dt64=True)
    prewhere_clause = f"\n    PREWHERE {prewhere} AND {span_pred}" if prewhere else ""
    if not prewhere:
        where = f"{where} AND {span_pred}" if where else span_pred
    return from_table, asn_expr, prewhere_clause, where, params, use_mat


def _fetch_raw_gap_probe(
    service: HighScaleService,
    req: CmcdRequest,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
) -> dict[str, Any]:
    from backend.high_scale.cmcd_rollup import (
        GAP_PROBE_CHUNK_MINUTES,
        MAX_GAP_MINUTES,
        MAX_GAP_SPANS,
        _minute_in_pred_sql,
        _span_pred_sql,
        _split_probe_spans,
    )

    whole_minutes, sub_spans = _split_probe_spans(spans)
    probe_plan: list[
        tuple[
            tuple[tuple[datetime, datetime], ...],
            str | None,
            tuple[datetime, ...],
            tuple[tuple[datetime, datetime], ...],
        ]
    ] = []
    if whole_minutes and len(spans) <= MAX_GAP_SPANS and len(whole_minutes) > GAP_PROBE_CHUNK_MINUTES:
        probe_plan.append((spans, None, whole_minutes, sub_spans))
    elif whole_minutes:
        one_min = timedelta(minutes=1)
        for idx in range(0, len(whole_minutes), GAP_PROBE_CHUNK_MINUTES):
            chunk = whole_minutes[idx : idx + GAP_PROBE_CHUNK_MINUTES]
            chunk_spans: tuple[tuple[datetime, datetime], ...] = ((chunk[0], chunk[-1] + one_min),)
            probe_plan.append((chunk_spans, _minute_in_pred_sql("event_timestamp", chunk), chunk, ()))
        if sub_spans:
            if len(probe_plan) == 1:
                only_spans, only_pred, only_whole, _ = probe_plan[0]
                merged_pred = f"({only_pred} OR {_span_pred_sql('event_timestamp', sub_spans, dt64=True)})"
                probe_plan[0] = ((*only_spans, *sub_spans), merged_pred, only_whole, sub_spans)
            else:
                probe_plan.append((sub_spans, _span_pred_sql("event_timestamp", sub_spans, dt64=True), (), sub_spans))
    elif sub_spans:
        probe_plan.append((sub_spans, _span_pred_sql("event_timestamp", sub_spans, dt64=True), (), sub_spans))
    else:
        return {"events": 0, "presence_bits": 0, "non_empty_minutes": [], "edge_events": 0}

    branch_sqls: list[str] = []
    union_params: dict[str, Any] = {}
    is_union = len(probe_plan) > 1
    for branch_idx, (chunk_spans, chunk_pred, chunk_whole, chunk_sub) in enumerate(probe_plan):
        from_table, asn_expr, prewhere_clause, where, params, use_mat = _raw_span_scope(
            service, req, chunk_spans, live_ch=live_ch, pred_sql=chunk_pred
        )
        if is_union:
            start_key = f"gp_s_{branch_idx}"
            end_key = f"gp_e_{branch_idx}"
            prewhere_clause = prewhere_clause.replace(
                "{start:DateTime64(3)}", f"{{{start_key}:DateTime64(3)}}"
            ).replace("{end:DateTime64(3)}", f"{{{end_key}:DateTime64(3)}}")
            where = where.replace("{start:DateTime64(3)}", f"{{{start_key}:DateTime64(3)}}").replace(
                "{end:DateTime64(3)}", f"{{{end_key}:DateTime64(3)}}"
            )
            for k, v in params.items():
                if k not in ("start", "end"):
                    union_params[k] = v
            union_params[start_key] = params["start"]
            union_params[end_key] = params["end"]
        else:
            union_params = params
        events_sql = _events_sql(
            ("ts", "sid", "cid", "ot", "sf", "st", "country", "asn", "bl", "br", "mtp", "tb", "bs", "su"),
            from_table=from_table,
            asn_expr=asn_expr,
            prewhere_clause=prewhere_clause,
            where=where,
            use_mat=use_mat,
        )
        extra_selects: list[str] = []
        if chunk_sub and chunk_whole:
            sub_ts_pred = _span_pred_sql("ts", chunk_sub, dt64=True)
            extra_selects.append(f"countIf({sub_ts_pred}) AS edge_events")
            extra_selects.append(
                f"arraySort(groupUniqArrayIf({MAX_GAP_MINUTES})"
                f"(toUInt32(toUnixTimestamp(toStartOfMinute(ts))), NOT ({sub_ts_pred}))) AS non_empty_minutes"
            )
        elif chunk_sub:
            extra_selects.append("count() AS edge_events")
            extra_selects.append("CAST([], 'Array(UInt32)') AS non_empty_minutes")
        else:
            extra_selects.append("toUInt64(0) AS edge_events")
            extra_selects.append(
                f"arraySort(groupUniqArray({MAX_GAP_MINUTES})"
                "(toUInt32(toUnixTimestamp(toStartOfMinute(ts))))) AS non_empty_minutes"
            )
        branch_sqls.append(
            "SELECT "
            "count() AS events, "
            "toUInt32("
            "if(countIf(bl IS NOT NULL) > 0, 1, 0) + "
            "if(countIf(br IS NOT NULL) > 0, 2, 0) + "
            "if(countIf(bs IS NOT NULL) > 0, 4, 0) + "
            "if(countIf(mtp IS NOT NULL) > 0, 8, 0) + "
            "if(countIf(ot != '') > 0, 16, 0) + "
            "if(countIf(sf != '') > 0, 32, 0) + "
            "if(countIf(st != '') > 0, 64, 0) + "
            "if(countIf(su IS NOT NULL) > 0, 128, 0) + "
            "if(countIf(tb IS NOT NULL) > 0, 256, 0) + "
            "if(countIf(cid != '') > 0, 512, 0) + "
            "if(countIf(country != '') > 0, 1024, 0) + "
            "if(countIf(asn IS NOT NULL AND asn > 0) > 0, 2048, 0) + "
            "if(countIf(sid = '') > 0, 4096, 0)"
            ") AS presence_bits, "
            f"{', '.join(extra_selects)} FROM ({events_sql})"
        )
    if is_union:
        sql = (
            "/* cmcd_rollup:gap_probe */ SELECT "
            "toUInt64(sum(events)) AS events, "
            "toUInt32(groupBitOr(presence_bits)) AS presence_bits, "
            "toUInt64(sum(edge_events)) AS edge_events, "
            "arraySort(groupUniqArrayArray(non_empty_minutes)) AS non_empty_minutes "
            f"FROM ({' UNION ALL '.join(branch_sqls)})"
        )
    else:
        sql = f"/* cmcd_rollup:gap_probe */ {branch_sqls[0]}"
    rows = service.client.execute(sql, union_params)
    if not rows:
        return {"events": 0, "presence_bits": 0, "non_empty_minutes": [], "edge_events": 0}
    row = rows[0]
    non_empty_set = {
        item for item in (row.get("non_empty_minutes") or ()) if not isinstance(item, bool) and isinstance(item, int)
    }
    return {
        "events": int(row.get("events") or 0),
        "presence_bits": int(row.get("presence_bits") or 0),
        "edge_events": int(row.get("edge_events") or 0),
        "non_empty_minutes": sorted(non_empty_set),
    }


def _raw_edge_session_sql(
    service: HighScaleService,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
    cols: Sequence[str],
) -> str:
    """Build a raw cmcd_projection_facts SELECT over edge spans without binding {start}/{end}."""
    from backend.high_scale.cmcd_rollup import _span_pred_sql

    from_table = "cmcd_projection_facts"
    use_mat = _use_materialized_cmcd_cols(service.client, from_table)
    span_pred = _span_pred_sql("event_timestamp", spans, dt64=True)
    sid_pred = "_cmcd_sid != ''" if use_mat else "cmcd['sid'] != ''"
    cmcd_clause = (
        "_cmcd_has_event = 1"
        if use_mat
        else "(cmcd['sid'] != '' OR mapContains(cmcd, 'br') OR mapContains(cmcd, 'bl') OR mapContains(cmcd, 'ot'))"
    )
    batch_clause = visible_rollup_publication_fence_sql("cmcd")
    prewhere_parts = [
        "service_id={service_id:String}",
        "publication_state='visible'",
        span_pred,
        *([cmcd_clause, sid_pred] if live_ch else []),
    ]
    where_parts = [batch_clause, *([] if live_ch else [cmcd_clause, sid_pred])]
    prewhere_clause = f"\n    PREWHERE {' AND '.join(prewhere_parts)}"
    mtp_raw_expr = "_cmcd_mtp" if use_mat else "toFloat64OrNull(cmcd['mtp'])"
    extra_exprs = {
        "asn": "toUInt32(ifNull(asn, 0)) AS asn",
        "mtp_slot": f"{_cmcd_hist_slot_sql(mtp_raw_expr)} AS mtp_slot",
    }
    return _events_sql(
        (*cols, "sample_w"),
        from_table=from_table,
        asn_expr="toUInt32(ifNull(asn, 0)) AS asn",
        prewhere_clause=prewhere_clause,
        where=" AND ".join(where_parts),
        use_mat=use_mat,
        extra_exprs=extra_exprs,
    )


def _fetch_raw_gap_summary(
    service: HighScaleService,
    req: CmcdRequest,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
    has_video_filter: bool,
    req_ts: Mapping[str, bool],
    want_overview: bool,
    bucket_seconds: int,
    include_quantiles: bool,
    include_overview_mtp: bool = False,
) -> dict[str, Any]:
    from backend.high_scale.cmcd_rollup import _exact_hist_cdf_sql

    from_table, asn_expr, prewhere_clause, where, params, use_mat = _raw_span_scope(
        service, req, spans, live_ch=live_ch
    )
    params = {**params, "bucket_seconds": int(bucket_seconds)}
    need_ts_group = any(req_ts[k] for k in ("buffer_health_ts", "bitrate_ts", "throughput_ts", "startup_ts"))
    cols = ["ts", "ot", "bl", "br", "tb", "bs", "su", "sample_w"]
    if (include_quantiles and req_ts.get("throughput_ts")) or include_overview_mtp:
        cols.append("mtp")
    events_sql = _events_sql(
        cols,
        from_table=from_table,
        asn_expr=asn_expr,
        prewhere_clause=prewhere_clause,
        where=where,
        use_mat=use_mat,
    )
    sel = [
        "grouping(bucket_ts) AS is_overall" if need_ts_group else "toUInt8(1) AS is_overall",
        "bucket_ts" if need_ts_group else "toUInt32(0) AS bucket_ts",
        "toFloat64(sum(sample_w)) AS events",
        "toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt",
        "toFloat64(sumIf(sample_w, su = 1)) AS su_true_cnt",
    ]
    if has_video_filter:
        sel += [
            f"toFloat64(sumIf(br * sample_w, {_VIDEO} AND br IS NOT NULL)) AS br_sum_v",
            f"toFloat64(sumIf(sample_w, {_VIDEO} AND br IS NOT NULL)) AS br_cnt_v",
            f"toFloat64(sumIf(bl * sample_w, {_VIDEO} AND bl IS NOT NULL)) AS bl_sum_v",
            f"toFloat64(sumIf(sample_w, {_VIDEO} AND bl IS NOT NULL)) AS bl_cnt_v",
            f"toFloat64(sumIf((br / tb) * sample_w, {_VIDEO} AND br IS NOT NULL AND tb IS NOT NULL AND tb > 0)) AS util_sum_v",
            f"toFloat64(sumIf(sample_w, {_VIDEO} AND br IS NOT NULL AND tb IS NOT NULL AND tb > 0)) AS util_cnt_v",
        ]
    else:
        sel += [
            "toFloat64(sumIf(br * sample_w, br IS NOT NULL)) AS br_sum_all",
            "toFloat64(sumIf(sample_w, br IS NOT NULL)) AS br_cnt_all",
            "toFloat64(sumIf(bl * sample_w, bl IS NOT NULL)) AS bl_sum_all",
            "toFloat64(sumIf(sample_w, bl IS NOT NULL)) AS bl_cnt_all",
            "toFloat64(sumIf((br / tb) * sample_w, br IS NOT NULL AND tb IS NOT NULL AND tb > 0)) AS util_sum_all",
            "toFloat64(sumIf(sample_w, br IS NOT NULL AND tb IS NOT NULL AND tb > 0)) AS util_cnt_all",
        ]
    outer_q_exprs: list[str] = []
    if include_quantiles and req_ts.get("buffer_health_ts"):
        bl_cond = (
            f"{_VIDEO} AND bl IS NOT NULL AND isFinite(ifNull(bl, 0.0))"
            if has_video_filter
            else "bl IS NOT NULL AND isFinite(ifNull(bl, 0.0))"
        )
        sel.append(f"sumMapIf([{_cmcd_hist_slot_sql('bl')}], [sample_w], {bl_cond}) AS _bl_m")
        q_alias = "_bl_q" if has_video_filter else "_bl_q_all"
        outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95), is_tuple=True)} AS {q_alias}")
    mtp_cond = (
        f"{_VIDEO} AND mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
        if has_video_filter
        else "mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
    )
    has_mtp_sel = False
    if include_quantiles and req_ts.get("throughput_ts"):
        sel.append(f"sumMapIf([{_cmcd_hist_slot_sql('mtp')}], [sample_w], {mtp_cond}) AS _mtp_m")
        has_mtp_sel = True
        q_alias = "_mtp_q" if has_video_filter else "_mtp_q_all"
        outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99), is_tuple=True)} AS {q_alias}")
    if include_overview_mtp:
        if not has_mtp_sel:
            sel.append(f"sumMapIf([{_cmcd_hist_slot_sql('mtp')}], [sample_w], {mtp_cond}) AS _mtp_m")
        outer_q_exprs.append(
            "if(is_overall = 1, CAST(_mtp_m, 'Map(UInt16, Float64)'), CAST(map(), 'Map(UInt16, Float64)')) AS _ov_mtp_m"
        )
    if need_ts_group and want_overview:
        group_sql = "GROUP BY GROUPING SETS ((bucket_ts), ()) ORDER BY is_overall, bucket_ts"
    elif need_ts_group:
        group_sql = "GROUP BY bucket_ts ORDER BY bucket_ts"
    else:
        group_sql = ""
    inner_sql = (
        f"SELECT {', '.join(sel)} FROM ("
        "SELECT toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
        + ", ".join(c for c in cols if c != "ts")
        + f" FROM ({events_sql})) {group_sql}"
    )
    if outer_q_exprs:
        suffix = "_v" if has_video_filter else "_all"
        base_cols = (
            f"is_overall, bucket_ts, events, bs_true_cnt, su_true_cnt, "
            f"br_sum{suffix}, br_cnt{suffix}, bl_sum{suffix}, bl_cnt{suffix}, util_sum{suffix}, util_cnt{suffix}"
        )
        sql = f"/* cmcd_rollup:gap_summary */ SELECT {base_cols}, {', '.join(outer_q_exprs)} FROM ({inner_sql})"
    else:
        sql = f"/* cmcd_rollup:gap_summary */ {inner_sql}"
    rows = service.client.execute(sql, params)
    overall = next((r for r in rows if int(r.get("is_overall") or 0) == 1), {})
    ts_rows = [r for r in rows if int(r.get("is_overall") or 0) == 0] if need_ts_group else []
    return {"_gap_summary_overall": overall, "_gap_summary_ts": ts_rows}


def _fetch_raw_gap_quantiles(
    service: HighScaleService,
    req: CmcdRequest,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
    has_video_filter: bool,
    req_ts: Mapping[str, bool],
    bucket_seconds: int,
) -> list[dict[str, Any]]:
    from backend.high_scale.cmcd_rollup import _exact_hist_cdf_sql

    from_table, asn_expr, prewhere_clause, where, params, use_mat = _raw_span_scope(
        service, req, spans, live_ch=live_ch
    )
    params = {**params, "bucket_seconds": int(bucket_seconds)}
    cols = ["ts", "ot", "sample_w"]
    sel = ["toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts"]
    outer_q_exprs: list[str] = []
    if req_ts.get("buffer_health_ts"):
        cols.append("bl")
        bl_cond = (
            f"{_VIDEO} AND bl IS NOT NULL AND isFinite(ifNull(bl, 0.0))"
            if has_video_filter
            else "bl IS NOT NULL AND isFinite(ifNull(bl, 0.0))"
        )
        sel.append(f"sumMapIf([{_cmcd_hist_slot_sql('bl')}], [sample_w], {bl_cond}) AS _bl_m")
        q_alias = "_bl_q" if has_video_filter else "_bl_q_all"
        outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95), is_tuple=True)} AS {q_alias}")
    if req_ts.get("throughput_ts"):
        cols.append("mtp")
        mtp_cond = (
            f"{_VIDEO} AND mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
            if has_video_filter
            else "mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
        )
        sel.append(f"sumMapIf([{_cmcd_hist_slot_sql('mtp')}], [sample_w], {mtp_cond}) AS _mtp_m")
        q_alias = "_mtp_q" if has_video_filter else "_mtp_q_all"
        outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99), is_tuple=True)} AS {q_alias}")
    events_sql = _events_sql(
        cols,
        from_table=from_table,
        asn_expr=asn_expr,
        prewhere_clause=prewhere_clause,
        where=where,
        use_mat=use_mat,
    )
    sql = (
        f"/* cmcd_rollup:gap_quantiles */ SELECT bucket_ts, {', '.join(outer_q_exprs)} FROM ("
        f"SELECT {', '.join(sel)} FROM ({events_sql}) GROUP BY bucket_ts"
        ") ORDER BY bucket_ts"
    )
    return list(service.client.execute(sql, params))


def _fetch_raw_gap_dims(
    service: HighScaleService,
    req: CmcdRequest,
    spans: tuple[tuple[datetime, datetime], ...],
    *,
    live_ch: bool,
    dim_names: list[str],
) -> list[dict[str, Any]]:
    from_table, asn_expr, prewhere_clause, where, params, use_mat = _raw_span_scope(
        service, req, spans, live_ch=live_ch
    )
    wanted_dims = {d.strip("'") for d in dim_names}
    cols: list[str] = ["sample_w"]
    if "ot" in wanted_dims or "ladder" in wanted_dims:
        cols.append("ot")
    if "st" in wanted_dims:
        cols.append("st")
    if "ladder" in wanted_dims:
        cols.extend(["br", "bs"])
    events_sql = _events_sql(
        cols,
        from_table=from_table,
        asn_expr=asn_expr,
        prewhere_clause=prewhere_clause,
        where=where,
        use_mat=use_mat,
    )
    dim_specs: list[tuple[str, str, str]] = []
    extra_selects: list[str] = []
    where_parts: list[str] = []
    if "ot" in wanted_dims:
        dim_specs.append(("ot", "ot", "ot != ''"))
        where_parts.append("ot != ''")
    if "st" in wanted_dims:
        dim_specs.append(("st", "st", "st != ''"))
        where_parts.append("st != ''")
    if "ladder" in wanted_dims:
        tier_expr = "toString(multiIf(br < 1000, 1, br < 2500, 2, br < 5000, 3, br < 10000, 4, 5))"
        ladder_expr = (
            f"if((({_VIDEO}) OR ot = '') AND br IS NOT NULL AND br > 0, "
            f"if({_VIDEO}, {tier_expr}, concat('all:', {tier_expr})), '') AS ladder_val"
        )
        extra_selects.append(ladder_expr)
        dim_specs.append(("ladder", "ladder_val", "ladder_val != ''"))
        where_parts.append(f"((({_VIDEO}) OR ot = '') AND br IS NOT NULL AND br > 0)")
    if not dim_specs:
        return []
    if len(dim_specs) == 1:
        dim_name, key_col, key_cond = dim_specs[0]
        if dim_name == "ladder":
            sql = (
                "/* cmcd_rollup:gap_dims */ "
                "SELECT 'ladder' AS dimension, ladder_val AS value, "
                "toFloat64(sum(sample_w)) AS request_count, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt, "
                "toFloat64(ifNull(sum(br * sample_w), 0.0)) AS br_sum, toFloat64(sum(sample_w)) AS br_cnt "
                f"FROM (SELECT sample_w, bs, br, {extra_selects[0]} FROM ({events_sql}) WHERE {key_cond}) "
                "GROUP BY ladder_val"
            )
        else:
            sql = (
                "/* cmcd_rollup:gap_dims */ "
                f"SELECT '{dim_name}' AS dimension, {key_col} AS value, "
                "toFloat64(sum(sample_w)) AS request_count, "
                "toFloat64(0) AS bs_true_cnt, toFloat64(0) AS br_sum, toFloat64(0) AS br_cnt "
                f"FROM ({events_sql}) WHERE {key_cond} GROUP BY {key_col}"
            )
        return list(service.client.execute(sql, params))
    has_ladder = "ladder" in wanted_dims
    dim_arms = ", ".join(f"grouping({col}) = 0, '{dname}'" for dname, col, _ in dim_specs[:-1])
    val_arms = ", ".join(f"grouping({col}) = 0, {col}" for _, col, _ in dim_specs[:-1])
    last_dim, last_col, _ = dim_specs[-1]
    gsets = ", ".join(f"({col})" for _, col, _ in dim_specs)
    having_any = " OR ".join(f"(grouping({col}) = 0 AND {cond})" for _, col, cond in dim_specs)
    inner_extra = f", {', '.join(extra_selects)}" if extra_selects else ""
    bs_expr = "toFloat64(if(grouping(ladder_val) = 0, sumIf(sample_w, bs = 1), 0))" if has_ladder else "toFloat64(0)"
    br_sum_expr = (
        "toFloat64(if(grouping(ladder_val) = 0, ifNull(sumIf(br * sample_w, ladder_val != ''), 0.0), 0.0))"
        if has_ladder
        else "toFloat64(0)"
    )
    br_cnt_expr = "toFloat64(if(grouping(ladder_val) = 0, sum(sample_w), 0))" if has_ladder else "toFloat64(0)"
    order_arms = ", ".join(f"dimension = '{dname}', {idx}" for idx, (dname, _, _) in enumerate(dim_specs[:-1]))
    sql = (
        "/* cmcd_rollup:gap_dims */ "
        f"SELECT multiIf({dim_arms}, '{last_dim}') AS dimension, "
        f"multiIf({val_arms}, {last_col}) AS value, "
        "toFloat64(sum(sample_w)) AS request_count, "
        f"{bs_expr} AS bs_true_cnt, {br_sum_expr} AS br_sum, {br_cnt_expr} AS br_cnt "
        f"FROM (SELECT {', '.join(cols)}{inner_extra} FROM ({events_sql}) WHERE {' OR '.join(where_parts)}) "
        f"GROUP BY GROUPING SETS ({gsets}) "
        f"HAVING {having_any} "
        f"ORDER BY multiIf({order_arms}, {len(dim_specs) - 1}), value"
    )
    return list(service.client.execute(sql, params))


def _cmcd_aggregates_compute(
    service: HighScaleService,
    req: CmcdRequest,
    start_time: str | None,
    end_time: str | None,
    sections: set[Any] | None,
    mask_ips: bool,
    *,
    allow_sampling: bool = True,
    _skip_rollup: bool = False,
) -> dict[str, Any]:
    start, end = parse_time_window(start_time, end_time, _DEFAULT_WINDOW, utc=True)
    eff_bs = clamp_bucket_seconds(int(req.bucket_seconds), start, end, max_buckets=8640)
    if eff_bs != int(req.bucket_seconds):
        req = req.model_copy(update={"bucket_seconds": eff_bs})
    from backend import config as svcconfig

    try:
        svc_cfg = svcconfig.load_config(service.service_id)
    except Exception:
        svc_cfg = None
    if svc_cfg is not None:
        cmcd_available = svcconfig.is_cmcd_enabled(svc_cfg) or ("cmcd_sid" in svcconfig.active_log_field_ids(svc_cfg))
    else:
        cmcd_available = True

    live_ch = _is_live_clickhouse_client(service.client)
    trace = HighScaleSections(service.service_id, "cmcd")
    if cmcd_rollup_read_enabled() and not _skip_rollup:
        prewhere_filters, where_filters, _, _ = _filter_clauses(
            req.filters or {}, service_id=service.service_id, table=request_facts_read_table()
        )
        if not prewhere_filters and not where_filters:
            from backend.high_scale.cmcd_rollup import try_cmcd_rollup_aggregates

            def _gap_summary(
                spans: tuple[tuple[datetime, datetime], ...],
                has_video_filter: bool,
                req_ts: dict[str, bool],
                want_overview: bool,
                bs: int,
                incl_q: bool,
                incl_ov_mtp: bool = False,
            ) -> dict[str, Any]:
                return _fetch_raw_gap_summary(
                    service,
                    req,
                    spans,
                    live_ch=live_ch,
                    has_video_filter=has_video_filter,
                    req_ts=req_ts,
                    want_overview=want_overview,
                    bucket_seconds=bs,
                    include_quantiles=incl_q,
                    include_overview_mtp=incl_ov_mtp,
                )

            rollup_result = try_cmcd_rollup_aggregates(
                service,
                req,
                start,
                end,
                sections,
                cmcd_available=cmcd_available,
                trace=trace,
                format_bucket_ts=_format_bucket_ts,
                pad_fn=_pad,
                round_fn=_round,
                sessions_ts_fn=_sessions_ts,
                asn_names_fn=_asn_names,
                duration_buckets=_DURATION_BUCKETS,
                bitrate_ladder_tiers=_BITRATE_LADDER_TIERS,
                raw_top_content_fn=lambda has_video_filter: _fetch_raw_top_content(
                    service,
                    req,
                    start,
                    end,
                    live_ch=live_ch,
                    has_video_filter=has_video_filter,
                ),
                raw_gap_probe_fn=lambda spans: _fetch_raw_gap_probe(service, req, spans, live_ch=live_ch),
                raw_gap_summary_fn=_gap_summary,
                raw_gap_quantiles_fn=lambda spans, has_video_filter, req_ts, bs: _fetch_raw_gap_quantiles(
                    service,
                    req,
                    spans,
                    live_ch=live_ch,
                    has_video_filter=has_video_filter,
                    req_ts=req_ts,
                    bucket_seconds=bs,
                ),
                raw_gap_dims_fn=lambda spans, dim_names: _fetch_raw_gap_dims(
                    service,
                    req,
                    spans,
                    live_ch=live_ch,
                    dim_names=dim_names,
                ),
                raw_non_additive_fn=lambda raw_sections: _cmcd_aggregates_compute(
                    service,
                    req,
                    start_time,
                    end_time,
                    raw_sections,
                    mask_ips,
                    allow_sampling=False,
                    _skip_rollup=True,
                ),
                raw_gap_sessions_sql_fn=lambda spans, cols: _raw_edge_session_sql(
                    service,
                    spans,
                    live_ch=live_ch,
                    cols=cols,
                ),
            )
            if rollup_result is not None:
                return rollup_result
    sample_stride = _cmcd_sample_stride((end - start).total_seconds()) if (live_ch and allow_sampling) else 1
    from_table, asn_expr, prewhere, where, params = _cmcd_scope(
        service, req, start, end, live_ch=live_ch, sample_stride=sample_stride
    )
    use_mat = _use_materialized_cmcd_cols(service.client, from_table)
    col_exprs = _MAT_EVENT_COL_EXPRS if use_mat else _EVENT_COL_EXPRS
    prewhere_clause = f"\n    PREWHERE {prewhere}" if prewhere else ""
    events = (
        _events_sql(
            ("ts", "sid", "cid", "ot", "sf", "st", "country", "asn", "bl", "br", "mtp", "tb", "bs", "su"),
            from_table=from_table,
            asn_expr=asn_expr,
            prewhere_clause=prewhere_clause,
            where=where,
            use_mat=True,
        )
        if use_mat
        else _EVENTS_BASE.format(from_table=from_table, asn_expr=asn_expr, prewhere_clause=prewhere_clause, where=where)
    )
    execute = service.client.execute
    # The page reads the video-only metrics when any event has an object type and the all-event ones otherwise,
    # so one flag per event is enough to compute only the variant it reads.
    one_variant = live_ch and use_mat
    video_col, video_cond = ("vid", "vid") if one_variant else ("ot", _VIDEO)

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
    flat_dims: list[tuple[str, str]] = []
    if req_ot:
        flat_dims.append(("ot", "ot"))
    if req_sf:
        flat_dims.append(("sf", "sf"))
    if req_ladder:
        flat_dims.append(("ladder", "ladder_k"))
    if req_st:
        flat_dims.append(("st", "st"))
    fold_probe_into_ts = live_ch and any(req_ts.values())
    fold_breakdowns_into_ts = bool(fold_probe_into_ts and flat_dims)
    need_ot_ts = (
        want_overview
        or req_ts["buffer_health_ts"]
        or req_ts["bitrate_ts"]
        or req_ts["throughput_ts"]
        or req_ot
        or req_content
        or req_country
        or req_asn
        or req_ladder
    )
    need_sess_vid = sum(bool(x) for x in (req_content, req_country, req_asn)) >= 2
    need_vid = one_variant and ((fold_probe_into_ts and need_ot_ts) or need_sess_vid)
    if one_variant:
        if need_vid:
            has_ot_any = bool(
                trace.run(
                    "has_ot_probe",
                    lambda: execute(
                        f"/* cmcd:has_ot_probe */ SELECT 1 AS ok FROM {from_table}{prewhere_clause}"
                        f" WHERE ({where}) AND _cmcd_ot != '' LIMIT 1",
                        params,
                    ),
                    source="projected_fact",
                    activity="overhead",
                )
            )
            vid_expr = "(_cmcd_ot = 'v') AS vid" if has_ot_any else "toUInt8(1) AS vid"
        else:
            vid_expr = "(_cmcd_ot = 'v') AS vid"
        extra_exprs = {"vid": vid_expr, "asn_key": "ifNull(toUInt64(asn) + 1, 0) AS asn_key"}
    else:
        extra_exprs = {}

    tasks: list[tuple[str, Callable[[], dict[str, Any]]]] = []
    if not fold_probe_into_ts:
        sid_probe_expr = "sid_h" if live_ch else "sid"
        probe_select = [
            "count() AS events",
            "max(sid_missing) AS missing_sid" if live_ch else "max(sid = '') AS missing_sid",
            f"uniqExact({sid_probe_expr}) AS sessions",
            "countIf(bl IS NOT NULL) AS has_bl",
            "countIf(br IS NOT NULL) AS has_br",
            "countIf(bs IS NOT NULL) AS has_bs",
            "countIf(mtp IS NOT NULL) AS has_mtp",
            "countIf(ot != '') AS has_ot",
            "countIf(sf != '') AS has_sf",
            "countIf(st != '') AS has_st",
            "countIf(su IS NOT NULL) AS has_su",
            "countIf(tb IS NOT NULL) AS has_tb",
            "countIf(cid != '') AS has_cid",
            "countIf(country != '') AS has_country",
            "countIf(asn IS NOT NULL) AS has_asn",
        ]
        if want_overview:
            probe_select += [
                f"uniqExactIf({sid_probe_expr}, bs = 1) AS rebuffer_sessions",
                "avgIf(br, ot = 'v') AS avg_br_v",
                "avg(br) AS avg_br_all",
                "avgIf(bl, ot = 'v') AS avg_bl_v",
                "avg(bl) AS avg_bl_all",
                "quantileTDigestIf(0.5)(mtp, ot = 'v') AS med_mtp_v",
                "quantileTDigest(0.5)(mtp) AS med_mtp_all",
            ]
        probe_from = (
            _events_sql(
                (
                    "sid_h",
                    "sid_missing",
                    "cid",
                    "ot",
                    "sf",
                    "st",
                    "country",
                    "asn",
                    "bl",
                    "br",
                    "mtp",
                    "tb",
                    "bs",
                    "su",
                ),
                from_table=from_table,
                asn_expr=asn_expr,
                prewhere_clause=prewhere_clause,
                where=where,
                use_mat=use_mat,
            )
            if live_ch
            else events
        )
        tasks.append(
            (
                "probe",
                lambda: {
                    "_probe": (
                        execute(f"/* cmcd:probe */ SELECT {', '.join(probe_select)} FROM ({probe_from})", params)
                        or [{}]
                    )[0]
                },
            )
        )

    def _ev(*cols: str) -> str:
        return _events_sql(
            cols,
            from_table=from_table,
            asn_expr=asn_expr,
            prewhere_clause=prewhere_clause,
            where=where,
            use_mat=use_mat,
            extra_exprs=extra_exprs,
        )

    need_peak_query = want_overview and not req_ts["sessions_ts"]
    need_duration_query = want_overview and not want_duration_dist
    if need_peak_query or need_duration_query:
        overview_events = _ev("ts", "sid_h" if live_ch else "sid")
        ov_sid = "sid_h" if live_ch else "sid"
        ov_hash = "sid_h" if live_ch else "cityHash64(sid)"

        def _run_overview_extras() -> dict[str, Any]:
            out: dict[str, Any] = {}
            if need_peak_query:
                peak_bucket = (
                    "toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND))"
                    if live_ch
                    else _BUCKET.format(column="ts")
                )
                peak = execute(
                    "/* cmcd:overview_peak */ SELECT max(viewers) AS peak_viewers FROM ("
                    f"SELECT uniqExact({ov_hash}) AS viewers FROM (" + overview_events + ") "
                    f"GROUP BY {peak_bucket})",
                    params,
                )
                out["_peak_viewers"] = int((peak[0].get("peak_viewers") if peak else 0) or 0)
            if need_duration_query:
                duration = execute(
                    "/* cmcd:overview_duration */ SELECT avg(duration) AS avg_duration FROM ("
                    "SELECT (toUnixTimestamp64Milli(max(ts)) - toUnixTimestamp64Milli(min(ts))) / 1000.0 AS duration "
                    f"FROM ({overview_events}) GROUP BY {ov_sid} HAVING duration > 0)",
                    params,
                )
                out["_avg_duration"] = duration[0].get("avg_duration") if duration else None
            return out

        tasks.append(("overview", _run_overview_extras))

    if any(req_ts.values()):
        if fold_probe_into_ts:
            ts_proj = [
                "toUnixTimestamp(toStartOfInterval(event_timestamp, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts",
                col_exprs["sid_missing"],
            ]
            need_sid_ts = (
                req_ts["sessions_ts"] or want_overview or (fold_breakdowns_into_ts and (req_sf or req_ladder or req_st))
            )
            if need_sid_ts:
                ts_proj.append(col_exprs["sid_h"])
            if need_ot_ts:
                ts_proj.append(col_exprs["ot"])
                if one_variant:
                    ts_proj.append(extra_exprs["vid"])
            need_bl_ts = (
                want_overview
                or req_ts["buffer_health_ts"]
                or req_ts["sessions_ts"]
                or req_content
                or req_country
                or req_asn
                or req_ladder
            )
            if need_bl_ts:
                ts_proj.append(col_exprs["bl"])
            need_bs_ts = need_bl_ts
            if need_bs_ts:
                ts_proj.append(col_exprs["bs"])
            need_br_ts = want_overview or req_ts["bitrate_ts"] or req_ladder
            if need_br_ts:
                ts_proj.append(col_exprs["br"])
            if req_ts["bitrate_ts"]:
                ts_proj.append(col_exprs["tb"])
            need_mtp_ts = want_overview or req_ts["throughput_ts"]
            if need_mtp_ts:
                ts_proj.append(col_exprs["mtp"])
            if req_ts["startup_ts"]:
                ts_proj.append(col_exprs["su"])
            if req_content:
                ts_proj.append(
                    "toUInt8(_cmcd_cid != '') AS has_cid_f" if use_mat else "toUInt8(cmcd['cid'] != '') AS has_cid_f"
                )
            if req_country:
                ts_proj.append("toUInt8(country != '') AS has_country_f")
            if req_asn:
                asn_flag_expr = (
                    _request_asn_expr(from_table) if from_table in ("request_facts", REQUEST_FACTS_V2_TABLE) else "asn"
                )
                ts_proj.append(f"toUInt8({asn_flag_expr} IS NOT NULL) AS has_asn_f")
            if req_sf:
                ts_proj.append(col_exprs["sf"])
            if req_st:
                ts_proj.append(col_exprs["st"])
            if fold_breakdowns_into_ts and req_ladder:
                ot_raw = col_exprs["ot"].rsplit(" AS ", 1)[0]
                br_raw = col_exprs["br"].rsplit(" AS ", 1)[0]
                ts_proj.append(
                    f"if({br_raw} IS NOT NULL AND {br_raw} > 0 AND (({ot_raw} = 'v') OR {ot_raw} = ''), "
                    f"if({ot_raw} = 'v', "
                    f"multiIf({br_raw} < 1000, '1', {br_raw} < 2500, '2', {br_raw} < 5000, '3', {br_raw} < 10000, '4', '5'), "
                    f"multiIf({br_raw} < 1000, 'all:1', {br_raw} < 2500, 'all:2', {br_raw} < 5000, 'all:3', {br_raw} < 10000, 'all:4', 'all:5')"
                    "), '') AS ladder_k"
                )
            ts_sub = f"\n    SELECT {', '.join(ts_proj)}\n    FROM {from_table}{prewhere_clause}\n    WHERE {where}\n"

            def _run_timeseries() -> dict[str, Any]:
                if fold_breakdowns_into_ts:
                    kind_cases = ", ".join(f"grouping({col}) = 0, '{kind}'" for kind, col in flat_dims)
                    key_cases = ", ".join(f"grouping({col}) = 0, {col}" for _, col in flat_dims)
                    select = [
                        "grouping(bucket_ts) AS is_probe",
                        f"multiIf(grouping(bucket_ts) = 0, 'ts', {kind_cases}, 'probe') AS row_kind",
                        f"multiIf({key_cases}, '') AS bd_k",
                        "bucket_ts",
                        "count() AS events",
                        "max(sid_missing) AS missing_sid",
                    ]
                else:
                    select = [
                        "grouping(bucket_ts) AS is_probe",
                        "bucket_ts",
                        "count() AS events",
                        "max(sid_missing) AS missing_sid",
                    ]
                if need_bl_ts:
                    select.append("max(bl IS NOT NULL) AS has_bl")
                if need_br_ts:
                    select.append("max(br IS NOT NULL) AS has_br")
                if need_bs_ts:
                    select.append("max(bs IS NOT NULL) AS has_bs")
                if need_mtp_ts:
                    select.append("max(mtp IS NOT NULL) AS has_mtp")
                if need_ot_ts:
                    select.append("max(ot != '') AS has_ot")
                if req_ts["startup_ts"]:
                    select.append("max(su IS NOT NULL) AS has_su")
                if req_content:
                    select.append("max(has_cid_f) AS has_cid")
                if req_country:
                    select.append("max(has_country_f) AS has_country")
                if req_asn:
                    select.append("max(has_asn_f) AS has_asn")
                if req_sf:
                    select.append("max(sf != '') AS has_sf")
                if req_st:
                    select.append("max(st != '') AS has_st")
                sess_col = ""
                if req_ts["sessions_ts"]:
                    select += [
                        "uniqExact(sid_h) AS concurrent_sessions",
                        "uniqExactIf(sid_h, bs = 1) AS _reb_sess",
                        "_reb_sess * 100.0 / nullIf(concurrent_sessions, 0) AS rebuffer_session_pct",
                    ]
                    sess_col = "concurrent_sessions"
                elif want_overview or (fold_breakdowns_into_ts and (req_sf or req_ladder or req_st)):
                    select += [
                        "uniqExact(sid_h) AS sessions",
                        *(["uniqExactIf(sid_h, bs = 1) AS rebuffer_sessions"] if want_overview else []),
                    ]
                    sess_col = "sessions"
                if req_ts["buffer_health_ts"]:
                    select += [
                        f"quantilesTDigestIf(0.5, 0.95)(bl, {video_cond}) AS _bl_q",
                        "_bl_q[1] AS p50_buffer",
                        "_bl_q[2] AS p95_buffer",
                        "quantilesTDigest(0.5, 0.95)(bl) AS _bl_q_all",
                        "_bl_q_all[1] AS p50_buffer_all",
                        "_bl_q_all[2] AS p95_buffer_all",
                        "countIf(bs = 1) * 100.0 / nullIf(count(), 0) AS starvation_rate",
                    ]
                elif fold_breakdowns_into_ts and req_ladder:
                    select.append("countIf(bs = 1) * 100.0 / nullIf(count(), 0) AS starvation_rate")
                if want_overview:
                    select += [
                        f"avgIf(bl, {video_cond}) AS avg_bl_v",
                        "avg(bl) AS avg_bl_all",
                    ]
                ladder_br_col = ""
                if req_ts["bitrate_ts"]:
                    select += [
                        f"avgIf(br, {video_cond}) AS avg_bitrate",
                        "avg(br) AS avg_bitrate_all",
                        f"avgIf(br / tb, {video_cond} AND tb > 0) AS utilization_ratio",
                        "avgIf(br / tb, tb > 0) AS utilization_ratio_all",
                    ]
                    ladder_br_col = "avg_bitrate" if one_variant else "avg_bitrate_all"
                elif want_overview:
                    select += [
                        f"avgIf(br, {video_cond}) AS avg_br_v",
                        "avg(br) AS avg_br_all",
                    ]
                    ladder_br_col = "avg_br_v" if one_variant else "avg_br_all"
                elif fold_breakdowns_into_ts and req_ladder:
                    select.append(
                        f"avgIf(br, {video_cond}) AS _ladder_avg_br" if one_variant else "avg(br) AS _ladder_avg_br"
                    )
                    ladder_br_col = "_ladder_avg_br"
                if req_ts["throughput_ts"]:
                    select += [
                        f"quantilesTDigestIf(0.5, 0.95, 0.99)(mtp, {video_cond}) AS _mtp_q",
                        "_mtp_q[1] AS p50_throughput",
                        "_mtp_q[2] AS p95_throughput",
                        "_mtp_q[3] AS p99_throughput",
                        "quantilesTDigest(0.5, 0.95, 0.99)(mtp) AS _mtp_q_all",
                        "_mtp_q_all[1] AS p50_throughput_all",
                        "_mtp_q_all[2] AS p95_throughput_all",
                        "_mtp_q_all[3] AS p99_throughput_all",
                    ]
                elif want_overview:
                    select += [
                        f"quantileTDigestIf(0.5)(mtp, {video_cond}) AS med_mtp_v",
                        "quantileTDigest(0.5)(mtp) AS med_mtp_all",
                    ]
                if req_ts["startup_ts"]:
                    select.append("countIf(su = 1) * 100.0 / nullIf(count(), 0) AS startup_ratio")
                if one_variant:
                    select = [col for col in select if not col.endswith("_all")]
                gsets_sql = ", ".join(["(bucket_ts)", "()", *(f"({col})" for _, col in flat_dims)])
                rows = execute(
                    f"/* cmcd:timeseries */ WITH _ts_events AS ({ts_sub}) "
                    f"SELECT {', '.join(select)} FROM _ts_events "
                    f"GROUP BY GROUPING SETS ({gsets_sql}) ORDER BY is_probe, bucket_ts",
                    params,
                )
                if fold_breakdowns_into_ts:
                    probe_row: dict[str, Any] = {}
                    ts_rows: list[dict[str, Any]] = []
                    bd_rows: list[dict[str, Any]] = []
                    for r in rows:
                        rk = r.get("row_kind")
                        if rk == "probe":
                            probe_row = dict(r)
                        elif rk == "ts":
                            ts_rows.append({**r, "bucket": _format_bucket_ts(r["bucket_ts"])})
                        elif rk in ("ot", "sf", "ladder", "st"):
                            k_val = str(r.get("bd_k") or "")
                            if not k_val:
                                continue
                            ev_cnt = int(r.get("events") or 0)
                            bd_rows.append(
                                {
                                    "kind": rk,
                                    "k": k_val,
                                    "session_count": ev_cnt if rk == "ot" else int(r.get(sess_col) or 0),
                                    "request_count": ev_cnt,
                                    "rebuffer_rate": r.get("starvation_rate") if rk == "ladder" else None,
                                    "avg_br": r.get(ladder_br_col) if rk == "ladder" else None,
                                }
                            )
                else:
                    probe_row = dict(next((r for r in rows if int(r.get("is_probe") or 0) == 1), {}))
                    ts_rows = [
                        {**r, "bucket": _format_bucket_ts(r["bucket_ts"])}
                        for r in rows
                        if int(r.get("is_probe") or 0) == 0
                    ]
                    bd_rows = []
                if probe_row:
                    if req_ts["sessions_ts"]:
                        probe_row["sessions"] = probe_row.get("concurrent_sessions")
                        probe_row["rebuffer_sessions"] = probe_row.get("_reb_sess")
                    if req_ts["bitrate_ts"]:
                        probe_row["avg_br_v"] = probe_row.get("avg_bitrate")
                        probe_row["avg_br_all"] = probe_row.get("avg_bitrate_all")
                    if req_ts["throughput_ts"]:
                        probe_row["med_mtp_v"] = probe_row.get("p50_throughput")
                        probe_row["med_mtp_all"] = probe_row.get("p50_throughput_all")
                    if one_variant:
                        for metric in ("avg_br", "avg_bl", "med_mtp"):
                            probe_row[f"{metric}_all"] = probe_row.get(f"{metric}_v")
                out: dict[str, Any] = {"_probe": probe_row, "_ts_rows": ts_rows}
                if fold_breakdowns_into_ts:
                    out["_breakdown_rows"] = bd_rows
                return out

            tasks.append(("timeseries", _run_timeseries))
        else:
            ts_cols: list[str] = ["ts"]
            if req_ts["sessions_ts"]:
                ts_cols.extend(["sid", "bs"])
            if req_ts["buffer_health_ts"] or req_ts["bitrate_ts"] or req_ts["throughput_ts"]:
                ts_cols.append("ot")
            if req_ts["buffer_health_ts"]:
                ts_cols.append("bl")
                if "bs" not in ts_cols:
                    ts_cols.append("bs")
            if req_ts["bitrate_ts"]:
                ts_cols.extend(["br", "tb"])
            if req_ts["throughput_ts"]:
                ts_cols.append("mtp")
            if req_ts["startup_ts"]:
                ts_cols.append("su")
            ts_events = _ev(*ts_cols)

            def _run_timeseries() -> dict[str, Any]:
                select = [f"{_BUCKET.format(column='ts')} AS bucket"]
                if req_ts["sessions_ts"]:
                    select += [
                        "uniqExact(cityHash64(sid)) AS concurrent_sessions",
                        "uniqExactIf(cityHash64(sid), bs = 1) * 100.0 / nullIf(uniqExact(cityHash64(sid)), 0) AS rebuffer_session_pct",
                    ]
                if req_ts["buffer_health_ts"]:
                    select += [
                        f"quantilesTDigestIf(0.5, 0.95)(bl, {_VIDEO}) AS _bl_q",
                        "_bl_q[1] AS p50_buffer",
                        "_bl_q[2] AS p95_buffer",
                        "quantilesTDigest(0.5, 0.95)(bl) AS _bl_q_all",
                        "_bl_q_all[1] AS p50_buffer_all",
                        "_bl_q_all[2] AS p95_buffer_all",
                        "countIf(bs = 1) * 100.0 / nullIf(count(), 0) AS starvation_rate",
                    ]
                if req_ts["bitrate_ts"]:
                    select += [
                        f"avgIf(br, {_VIDEO}) AS avg_bitrate",
                        "avg(br) AS avg_bitrate_all",
                        f"avgIf(br / tb, {_VIDEO} AND tb > 0) AS utilization_ratio",
                        "avgIf(br / tb, tb > 0) AS utilization_ratio_all",
                    ]
                if req_ts["throughput_ts"]:
                    select += [
                        f"quantilesTDigestIf(0.5, 0.95, 0.99)(mtp, {_VIDEO}) AS _mtp_q",
                        "_mtp_q[1] AS p50_throughput",
                        "_mtp_q[2] AS p95_throughput",
                        "_mtp_q[3] AS p99_throughput",
                        "quantilesTDigest(0.5, 0.95, 0.99)(mtp) AS _mtp_q_all",
                        "_mtp_q_all[1] AS p50_throughput_all",
                        "_mtp_q_all[2] AS p95_throughput_all",
                        "_mtp_q_all[3] AS p99_throughput_all",
                    ]
                if req_ts["startup_ts"]:
                    select.append("countIf(su = 1) * 100.0 / nullIf(count(), 0) AS startup_ratio")
                rows = execute(
                    f"/* cmcd:timeseries */ SELECT {', '.join(select)} FROM ({ts_events}) GROUP BY bucket ORDER BY bucket",
                    params,
                )
                return {"_ts_rows": rows}

            tasks.append(("timeseries", _run_timeseries))

    req_content = wanted("top_content")
    req_country = wanted("rebuffer_by_country")
    req_asn = wanted("rebuffer_by_asn")
    req_ot = wanted("object_type_dist")
    req_sf = wanted("streaming_format_dist")
    req_ladder = wanted("bitrate_ladder")
    req_st = wanted("stream_type_dist")
    breakdown_cols = (
        "kind, k, session_count, request_count, rebuffer_rate, "
        "avg_br, avg_br_all, avg_bl, avg_bl_all, median_mtp, median_mtp_all"
    )

    sess_dims: list[str] = []
    if req_content:
        sess_dims.append("content")
    if req_country:
        sess_dims.append("country")
    if req_asn:
        sess_dims.append("asn")

    sess_group_col = "sid_h" if live_ch else "sid"
    sess_bucket_expr = (
        "toString(toUnixTimestamp(toStartOfInterval(first_ts, INTERVAL {bucket_seconds:UInt32} SECOND)))"
        if live_ch
        else _BUCKET.format(column="first_ts")
    )
    want_any_sessions = bool(req_ts["sessions_ts"] or want_duration_dist)
    fold_sessions_and_breakdowns = bool(live_ch and want_any_sessions and len(sess_dims) >= 2)
    if want_any_sessions and not fold_sessions_and_breakdowns:
        if req_ts["sessions_ts"] and want_duration_dist:
            sess_events = _ev("ts", sess_group_col)

            def _run_sessions() -> dict[str, Any]:
                rows = execute(
                    "/* cmcd:sessions */ WITH sess AS ("
                    f"SELECT {sess_group_col}, min(ts) AS first_ts, "
                    "(toUnixTimestamp64Milli(max(ts)) - toUnixTimestamp64Milli(min(ts))) / 1000.0 AS duration "
                    f"FROM ({sess_events}) GROUP BY {sess_group_col}) "
                    f"SELECT 'new_sessions' AS kind, {sess_bucket_expr} AS k, "
                    "toUInt64(count()) AS session_count, toFloat64(0) AS positive_duration_sum, "
                    "toUInt64(0) AS positive_duration_count FROM sess GROUP BY k "
                    "UNION ALL "
                    "SELECT 'duration' AS kind, toString(multiIf(duration < 30, 1, duration < 120, 2, "
                    "duration < 300, 3, duration < 600, 4, duration < 1800, 5, duration < 3600, 6, 7)) AS k, "
                    "toUInt64(count()) AS session_count, toFloat64(sumIf(duration, duration > 0)) AS positive_duration_sum, "
                    "toUInt64(countIf(duration > 0)) AS positive_duration_count FROM sess GROUP BY k",
                    params,
                )
                new_sessions: dict[str, int] = {}
                dur_rows: list[dict[str, Any]] = []
                for row in rows:
                    if row.get("kind") == "new_sessions":
                        b_key = _format_bucket_ts(row["k"]) if live_ch else str(row["k"])
                        new_sessions[b_key] = int(row.get("session_count") or 0)
                    elif row.get("kind") == "duration":
                        dur_rows.append(row)
                dur_rows.sort(key=lambda r: int(r["k"]))
                out: dict[str, Any] = {
                    "_new_sessions": new_sessions,
                    "session_duration_dist": [
                        {
                            "duration_bucket": _DURATION_BUCKETS[int(row["k"])],
                            "session_count": _scale_count(row["session_count"], sample_stride),
                        }
                        for row in dur_rows
                    ],
                }
                if want_overview:
                    duration_count = sum(int(row.get("positive_duration_count") or 0) for row in dur_rows)
                    if duration_count > 0:
                        duration_sum = sum(float(row.get("positive_duration_sum") or 0.0) for row in dur_rows)
                        out["_avg_duration"] = duration_sum / duration_count
                    else:
                        out["_avg_duration"] = None
                return out

            tasks.append(("sessions", _run_sessions))
        elif req_ts["sessions_ts"]:
            sess_events = _ev("ts", sess_group_col)

            def _run_new_sessions() -> dict[str, Any]:
                first_seen = execute(
                    "/* cmcd:new_sessions */ SELECT "
                    f"{sess_bucket_expr} AS bucket, count() AS new_sessions FROM ("
                    f"SELECT {sess_group_col}, min(ts) AS first_ts FROM ({sess_events}) GROUP BY {sess_group_col}) GROUP BY bucket",
                    params,
                )
                return {
                    "_new_sessions": {
                        (_format_bucket_ts(row["bucket"]) if live_ch else str(row["bucket"])): int(
                            row["new_sessions"] or 0
                        )
                        for row in first_seen
                    }
                }

            tasks.append(("new_sessions", _run_new_sessions))
        elif want_duration_dist:
            sess_events = _ev("ts", sess_group_col)

            def _run_session_duration() -> dict[str, Any]:
                rows = execute(
                    "/* cmcd:session_duration_dist */ SELECT sort_order, count() AS session_count, "
                    "sumIf(duration, duration > 0) AS positive_duration_sum, countIf(duration > 0) AS positive_duration_count FROM ("
                    "SELECT duration, multiIf(duration < 30, 1, duration < 120, 2, duration < 300, 3, duration < 600, 4, "
                    "duration < 1800, 5, duration < 3600, 6, 7) AS sort_order FROM ("
                    "SELECT (toUnixTimestamp64Milli(max(ts)) - toUnixTimestamp64Milli(min(ts))) / 1000.0 AS duration "
                    f"FROM ({sess_events}) GROUP BY {sess_group_col})) GROUP BY sort_order ORDER BY sort_order",
                    params,
                )
                out: dict[str, Any] = {
                    "session_duration_dist": [
                        {
                            "duration_bucket": _DURATION_BUCKETS[int(row["sort_order"])],
                            "session_count": _scale_count(row["session_count"], sample_stride),
                        }
                        for row in rows
                    ]
                }
                if want_overview:
                    duration_count = sum(int(row.get("positive_duration_count") or 0) for row in rows)
                    if duration_count > 0:
                        duration_sum = sum(float(row.get("positive_duration_sum") or 0.0) for row in rows)
                        out["_avg_duration"] = duration_sum / duration_count
                    else:
                        out["_avg_duration"] = None
                return out

            tasks.append(("session_duration", _run_session_duration))

    if len(sess_dims) >= 2:
        null_br_bl_outer = (
            "CAST(NULL, 'Nullable(Float64)') AS avg_br, CAST(NULL, 'Nullable(Float64)') AS avg_br_all, "
            "CAST(NULL, 'Nullable(Float64)') AS avg_bl, CAST(NULL, 'Nullable(Float64)') AS avg_bl_all"
        )
        null_mtp_outer = (
            "CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all"
        )
        null_all_metrics = f"CAST(NULL, 'Nullable(Float64)') AS rebuffer_rate, {null_br_bl_outer}, {null_mtp_outer}"
        dur_zero_cols = ", toFloat64(0) AS positive_duration_sum, toUInt64(0) AS positive_duration_count"
        dur_suffix = dur_zero_cols if fold_sessions_and_breakdowns else ""
        outer_cols = (
            f"{breakdown_cols}, positive_duration_sum, positive_duration_count"
            if fold_sessions_and_breakdowns
            else breakdown_cols
        )
        branches: list[str] = []
        if fold_sessions_and_breakdowns:
            sess_inner_cols = ["sid_h"]
            if req_ts["sessions_ts"]:
                sess_inner_cols.append("min(ts) AS first_ts")
            if want_duration_dist:
                sess_inner_cols.append(
                    "(toUnixTimestamp64Milli(max(ts)) - toUnixTimestamp64Milli(min(ts))) / 1000.0 AS duration"
                )
            sess_inner = f"SELECT {', '.join(sess_inner_cols)} FROM ({_ev('ts', 'sid_h')}) GROUP BY sid_h"
            dur_bucket_expr = (
                "toString(multiIf(duration < 30, 1, duration < 120, 2, "
                "duration < 300, 3, duration < 600, 4, duration < 1800, 5, duration < 3600, 6, 7))"
            )
            if req_ts["sessions_ts"] and want_duration_dist:
                sess_branch = (
                    "SELECT multiIf(grouping(ns_bucket) = 0, 'new_sessions', grouping(dur_bucket) = 0, 'duration', '') AS kind, "
                    "multiIf(grouping(ns_bucket) = 0, ns_bucket, grouping(dur_bucket) = 0, dur_bucket, '') AS k, "
                    f"toUInt64(count()) AS session_count, toUInt64(0) AS request_count, {null_all_metrics}, "
                    "if(grouping(dur_bucket) = 0, toFloat64(sum(duration)), toFloat64(0)) AS positive_duration_sum, "
                    "if(grouping(dur_bucket) = 0, toUInt64(count()), toUInt64(0)) AS positive_duration_count "
                    f"FROM (SELECT {sess_bucket_expr} AS ns_bucket, {dur_bucket_expr} AS dur_bucket, duration "
                    f"FROM ({sess_inner})) "
                    "GROUP BY GROUPING SETS ((ns_bucket), (dur_bucket)) "
                    "HAVING (grouping(ns_bucket) = 0 AND ns_bucket != '') OR (grouping(dur_bucket) = 0 AND dur_bucket != '')"
                )
            elif req_ts["sessions_ts"]:
                sess_branch = (
                    f"SELECT 'new_sessions' AS kind, {sess_bucket_expr} AS k, "
                    f"toUInt64(count()) AS session_count, toUInt64(0) AS request_count, {null_all_metrics}{dur_zero_cols} "
                    f"FROM ({sess_inner}) GROUP BY k HAVING k != ''"
                )
            else:
                sess_branch = (
                    f"SELECT 'duration' AS kind, {dur_bucket_expr} AS k, "
                    f"toUInt64(count()) AS session_count, toUInt64(0) AS request_count, {null_all_metrics}, "
                    "toFloat64(sum(duration)) AS positive_duration_sum, "
                    "toUInt64(count()) AS positive_duration_count "
                    f"FROM ({sess_inner}) GROUP BY k HAVING k != ''"
                )
            branches.append(sess_branch)
        if req_country:
            mtp_v, mtp_v_n, mtp_all, mtp_all_n = (
                ("sess_mtp", "sess_mtp_reqs", "sess_mtp", "sess_mtp_reqs")
                if one_variant
                else ("median_mtp", "mtp_reqs", "median_mtp_all", "mtp_reqs_all")
            )
            all_mtp_inner = (
                ""
                if one_variant
                else ", quantileTDigest(0.5)(mtp) AS median_mtp_all, countIf(mtp IS NOT NULL) AS mtp_reqs_all"
            )
            country_branch = (
                f"SELECT {outer_cols} FROM ("
                "SELECT 'country' AS kind, country AS k, toUInt64(count()) AS session_count, "
                "toUInt64(0) AS request_count, "
                "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"{null_br_bl_outer}, "
                f"toNullable(sumIf({mtp_v} * {mtp_v_n}, {mtp_v} IS NOT NULL) / nullIf(sumIf({mtp_v_n}, {mtp_v} IS NOT NULL), 0)) AS median_mtp, "
                f"toNullable(sumIf({mtp_all} * {mtp_all_n}, {mtp_all} IS NOT NULL) / nullIf(sumIf({mtp_all_n}, {mtp_all} IS NOT NULL), 0)) AS median_mtp_all"
                f"{dur_suffix} "
                "FROM ("
                "SELECT country, sid_h, max(if(bs = 1, 1, 0)) AS had_rebuffer, "
                f"quantileTDigestIf(0.5)(mtp, {video_cond}) AS {mtp_v}, "
                f"countIf({video_cond} AND mtp IS NOT NULL) AS {mtp_v_n}{all_mtp_inner} "
                f"FROM ({_ev('sid_h', video_col, 'bs', 'country', 'mtp')}) WHERE country != '' GROUP BY country, sid_h"
                ") GROUP BY country ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32})"
            )
            branches.append(country_branch)
        if req_content or req_asn:
            if live_ch:
                all_suffix = "" if one_variant else "_all"
                br_bl_inner = [
                    f"sumIf(br, {video_cond} AND br IS NOT NULL) AS sum_br",
                    f"countIf({video_cond} AND br IS NOT NULL) AS br_reqs",
                    "sumIf(br, br IS NOT NULL) AS sum_br_all",
                    "countIf(br IS NOT NULL) AS br_reqs_all",
                    f"sumIf(bl, {video_cond} AND bl IS NOT NULL) AS sum_bl",
                    f"countIf({video_cond} AND bl IS NOT NULL) AS bl_reqs",
                    "sumIf(bl, bl IS NOT NULL) AS sum_bl_all",
                    "countIf(bl IS NOT NULL) AS bl_reqs_all",
                ]
                br_bl_tagged = [
                    "sum_br",
                    "br_reqs",
                    "sum_br_all",
                    "br_reqs_all",
                    "sum_bl",
                    "bl_reqs",
                    "sum_bl_all",
                    "bl_reqs_all",
                ]
                br_bl_outer = (
                    "toNullable(sum(sum_br) / nullIf(sum(br_reqs), 0)) AS avg_br, "
                    f"toNullable(sum(sum_br{all_suffix}) / nullIf(sum(br_reqs{all_suffix}), 0)) AS avg_br_all, "
                    "toNullable(sum(sum_bl) / nullIf(sum(bl_reqs), 0)) AS avg_bl, "
                    f"toNullable(sum(sum_bl{all_suffix}) / nullIf(sum(bl_reqs{all_suffix}), 0)) AS avg_bl_all"
                )
                if one_variant:
                    br_bl_inner = [col for col in br_bl_inner if not col.endswith("_all")]
                    br_bl_tagged = [col for col in br_bl_tagged if not col.endswith("_all")]
            else:
                br_bl_inner = [
                    f"avgIf(br, {_VIDEO}) AS avg_br",
                    f"countIf({_VIDEO} AND br IS NOT NULL) AS br_reqs",
                    "avg(br) AS avg_br_all",
                    "countIf(br IS NOT NULL) AS br_reqs_all",
                    f"avgIf(bl, {_VIDEO}) AS avg_bl",
                    f"countIf({_VIDEO} AND bl IS NOT NULL) AS bl_reqs",
                    "avg(bl) AS avg_bl_all",
                    "countIf(bl IS NOT NULL) AS bl_reqs_all",
                ]
                br_bl_tagged = [
                    "avg_br",
                    "br_reqs",
                    "avg_br_all",
                    "br_reqs_all",
                    "avg_bl",
                    "bl_reqs",
                    "avg_bl_all",
                    "bl_reqs_all",
                ]
                br_bl_outer = (
                    "toNullable(sumIf(avg_br * br_reqs, avg_br IS NOT NULL) / nullIf(sumIf(br_reqs, avg_br IS NOT NULL), 0)) AS avg_br, "
                    "toNullable(sumIf(avg_br_all * br_reqs_all, avg_br_all IS NOT NULL) / nullIf(sumIf(br_reqs_all, avg_br_all IS NOT NULL), 0)) AS avg_br_all, "
                    "toNullable(sumIf(avg_bl * bl_reqs, avg_bl IS NOT NULL) / nullIf(sumIf(bl_reqs, avg_bl IS NOT NULL), 0)) AS avg_bl, "
                    "toNullable(sumIf(avg_bl_all * bl_reqs_all, avg_bl_all IS NOT NULL) / nullIf(sumIf(bl_reqs_all, avg_bl_all IS NOT NULL), 0)) AS avg_bl_all"
                )
            br_bl_inner_sql = ", ".join(["max(if(bs = 1, 1, 0)) AS had_rebuffer", *br_bl_inner])
            asn_col, asn_value, asn_known = (
                ("asn_key", "toUInt32(asn_key - 1)", "asn_key != 0")
                if one_variant
                else ("asn", "asn", "asn IS NOT NULL")
            )
            if req_content and req_asn:
                br_bl_branch = (
                    f"SELECT {outer_cols} FROM ("
                    "SELECT out_kind AS kind, out_k AS k, session_count, toUInt64(0) AS request_count, rebuffer_rate, "
                    f"avg_br, avg_br_all, avg_bl, avg_bl_all, median_mtp, median_mtp_all{dur_suffix}, "
                    "row_number() OVER (PARTITION BY out_kind ORDER BY session_count DESC, out_k ASC) AS rn FROM ("
                    "SELECT kind AS out_kind, k AS out_k, toUInt64(count()) AS session_count, "
                    "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                    f"{br_bl_outer}, {null_mtp_outer} "
                    "FROM ("
                    "SELECT multiIf(g_cid = 0, 'content', g_asn = 0, 'asn', '') AS kind, "
                    f"multiIf(g_cid = 0, cid, g_asn = 0, toString({asn_value}), '') AS k, "
                    f"had_rebuffer, {', '.join(br_bl_tagged)} FROM ("
                    f"SELECT grouping(cid) AS g_cid, grouping({asn_col}) AS g_asn, cid, {asn_col}, sid_h, {br_bl_inner_sql} "
                    f"FROM ({_ev('sid_h', video_col, 'bs', 'cid', asn_col, 'br', 'bl')}) "
                    f"WHERE cid != '' OR {asn_known} "
                    f"GROUP BY GROUPING SETS ((cid, sid_h), ({asn_col}, sid_h)) "
                    f"HAVING (g_cid = 0 AND cid != '') OR (g_asn = 0 AND {asn_known})"
                    ")) GROUP BY kind, k)) WHERE rn <= {top_n:UInt32}"
                )
            else:
                dim_kind, dim_col, dim_k, dim_where = (
                    ("content", "cid", "cid", "cid != ''")
                    if req_content
                    else ("asn", asn_col, f"toString({asn_value})", asn_known)
                )
                br_bl_branch = (
                    f"SELECT {outer_cols} FROM ("
                    f"SELECT '{dim_kind}' AS kind, {dim_k} AS k, toUInt64(count()) AS session_count, "
                    "toUInt64(0) AS request_count, "
                    "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                    f"{br_bl_outer}, {null_mtp_outer}{dur_suffix} "
                    "FROM ("
                    f"SELECT {dim_col}, sid_h, {br_bl_inner_sql} "
                    f"FROM ({_ev('sid_h', video_col, 'bs', dim_col, 'br', 'bl')}) "
                    f"WHERE {dim_where} GROUP BY {dim_col}, sid_h"
                    f") GROUP BY {dim_col} ORDER BY session_count DESC, k ASC LIMIT {{top_n:UInt32}})"
                )
            branches.append(br_bl_branch)

        if fold_sessions_and_breakdowns and one_variant and (req_content or req_asn):
            # Keep country (per-session quantileTDigest) in its own branch so (asn_key, sid_h) groups
            # do not allocate unused TDigest states, while folding sessions/duration with content/asn.
            merged_branches: list[str] = [country_branch] if req_country else []
            ev_cols = ["sid_h", video_col, "bs", "br", "bl"]
            if want_any_sessions:
                ev_cols.append("ts")
            if req_content:
                ev_cols.append("cid")
            if req_asn:
                ev_cols.append("asn_key")
            gsets = ["(sid_h)"]
            if req_content:
                gsets.append("(cid, sid_h)")
            if req_asn:
                gsets.append("(asn_key, sid_h)")
            g_cid_expr = "grouping(cid)" if req_content else "toUInt8(1)"
            g_asn_expr = "grouping(asn_key)" if req_asn else "toUInt8(1)"
            inner_sel = [
                f"{g_cid_expr} AS g_cid",
                f"{g_asn_expr} AS g_asn",
                "cid" if req_content else "'' AS cid",
                "asn_key" if req_asn else "toUInt64(0) AS asn_key",
                "sid_h",
                "max(if(bs = 1, 1, 0)) AS had_rebuffer",
                f"sumIf(br, {video_cond} AND br IS NOT NULL) AS sum_br",
                f"countIf({video_cond} AND br IS NOT NULL) AS br_reqs",
                f"sumIf(bl, {video_cond} AND bl IS NOT NULL) AS sum_bl",
                f"countIf({video_cond} AND bl IS NOT NULL) AS bl_reqs",
            ]
            if req_ts["sessions_ts"]:
                inner_sel.append("min(ts) AS first_ts")
            if want_duration_dist:
                inner_sel.append(
                    "(toUnixTimestamp64Milli(max(ts)) - toUnixTimestamp64Milli(min(ts))) / 1000.0 AS duration"
                )
            having_parts = ["(g_cid = 1 AND g_asn = 1)"]
            if req_content:
                having_parts.append("(g_cid = 0 AND cid != '')")
            if req_asn:
                having_parts.append("(g_asn = 0 AND asn_key != 0)")
            kind_arms: list[str] = []
            k_arms: list[str] = []
            if req_content:
                kind_arms.append("g_cid = 0, 'content'")
                k_arms.append("g_cid = 0, cid")
            if req_asn:
                kind_arms.append("g_asn = 0, 'asn'")
                k_arms.append("g_asn = 0, toString(toUInt32(asn_key - 1))")
            ns_col = f"if(is_sess, {sess_bucket_expr}, '') AS ns_bucket" if req_ts["sessions_ts"] else "'' AS ns_bucket"
            dur_col = f"if(is_sess, {dur_bucket_expr}, '') AS dur_bucket" if want_duration_dist else "'' AS dur_bucket"
            dur_val_col = (
                "if(is_sess, duration, toFloat64(0)) AS duration" if want_duration_dist else "toFloat64(0) AS duration"
            )
            outer_gsets = [
                *(["(ns_bucket)"] if req_ts["sessions_ts"] else []),
                *(["(dur_bucket)"] if want_duration_dist else []),
                "(b_kind, b_k)",
            ]
            outer_having = [
                *(["(grouping(ns_bucket) = 0 AND ns_bucket != '')"] if req_ts["sessions_ts"] else []),
                *(["(grouping(dur_bucket) = 0 AND dur_bucket != '')"] if want_duration_dist else []),
                "(grouping(b_kind) = 0 AND b_kind != '')",
            ]
            outer_kind = (
                "multiIf("
                + (", grouping(ns_bucket) = 0, 'new_sessions'" if req_ts["sessions_ts"] else "")
                + (", grouping(dur_bucket) = 0, 'duration'" if want_duration_dist else "")
                + ", b_kind)"
            ).replace("multiIf(, ", "multiIf(")
            outer_k = (
                "multiIf("
                + (", grouping(ns_bucket) = 0, ns_bucket" if req_ts["sessions_ts"] else "")
                + (", grouping(dur_bucket) = 0, dur_bucket" if want_duration_dist else "")
                + ", b_k)"
            ).replace("multiIf(, ", "multiIf(")
            merged_branches.append(
                f"SELECT {outer_cols} FROM ("
                f"SELECT kind, k, session_count, toUInt64(0) AS request_count, rebuffer_rate, "
                f"avg_br, avg_br_all, avg_bl, avg_bl_all, "
                f"CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all, "
                f"positive_duration_sum, positive_duration_count, "
                f"row_number() OVER (PARTITION BY kind ORDER BY session_count DESC, k ASC) AS rn FROM ("
                f"SELECT {outer_kind} AS kind, {outer_k} AS k, "
                f"toUInt64(count()) AS session_count, "
                f"if(grouping(b_kind) = 0, toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)), CAST(NULL, 'Nullable(Float64)')) AS rebuffer_rate, "
                f"if(grouping(b_kind) = 0, toNullable(sum(sum_br) / nullIf(sum(br_reqs), 0)), CAST(NULL, 'Nullable(Float64)')) AS avg_br, "
                f"if(grouping(b_kind) = 0, toNullable(sum(sum_br) / nullIf(sum(br_reqs), 0)), CAST(NULL, 'Nullable(Float64)')) AS avg_br_all, "
                f"if(grouping(b_kind) = 0, toNullable(sum(sum_bl) / nullIf(sum(bl_reqs), 0)), CAST(NULL, 'Nullable(Float64)')) AS avg_bl, "
                f"if(grouping(b_kind) = 0, toNullable(sum(sum_bl) / nullIf(sum(bl_reqs), 0)), CAST(NULL, 'Nullable(Float64)')) AS avg_bl_all, "
                f"{'if(grouping(dur_bucket) = 0, toFloat64(sum(duration)), toFloat64(0))' if want_duration_dist else 'toFloat64(0)'} AS positive_duration_sum, "
                f"{'if(grouping(dur_bucket) = 0, toUInt64(count()), toUInt64(0))' if want_duration_dist else 'toUInt64(0)'} AS positive_duration_count "
                f"FROM ("
                f"SELECT (g_cid = 1 AND g_asn = 1) AS is_sess, "
                f"{ns_col}, {dur_col}, {dur_val_col}, "
                f"if(is_sess, '', multiIf({', '.join(kind_arms)}, '')) AS b_kind, "
                f"if(is_sess, '', multiIf({', '.join(k_arms)}, '')) AS b_k, "
                f"had_rebuffer, sum_br, br_reqs, sum_bl, bl_reqs "
                f"FROM ("
                f"SELECT {', '.join(inner_sel)} "
                f"FROM ({_ev(*ev_cols)}) "
                f"GROUP BY GROUPING SETS ({', '.join(gsets)}) "
                f"HAVING {' OR '.join(having_parts)}"
                f")) "
                f"GROUP BY GROUPING SETS ({', '.join(outer_gsets)}) "
                f"HAVING {' OR '.join(outer_having)}"
                f")) WHERE kind IN ('new_sessions', 'duration') OR rn <= {{top_n:UInt32}}"
            )
            sessions_and_breakdowns_sql = (
                f"/* cmcd:sessions_and_breakdowns */ SELECT {outer_cols} FROM ({' UNION ALL '.join(merged_branches)})"
            )
        elif fold_sessions_and_breakdowns:
            sessions_and_breakdowns_sql = (
                f"/* cmcd:sessions_and_breakdowns */ SELECT {outer_cols} FROM ({' UNION ALL '.join(branches)})"
            )

        if fold_sessions_and_breakdowns:

            def _run_sessions_and_breakdowns() -> dict[str, Any]:
                rows = execute(sessions_and_breakdowns_sql, params)
                new_sessions: dict[str, int] = {}
                dur_rows: list[dict[str, Any]] = []
                bd_rows: list[dict[str, Any]] = []
                for row in rows:
                    rk = row.get("kind")
                    if rk == "new_sessions":
                        new_sessions[_format_bucket_ts(row["k"])] = int(row.get("session_count") or 0)
                    elif rk == "duration":
                        dur_rows.append(row)
                    else:
                        bd_rows.append(row)
                out: dict[str, Any] = {"_session_breakdown_rows": bd_rows}
                if req_ts["sessions_ts"]:
                    out["_new_sessions"] = new_sessions
                if want_duration_dist:
                    dur_rows.sort(key=lambda r: int(r["k"]))
                    out["session_duration_dist"] = [
                        {
                            "duration_bucket": _DURATION_BUCKETS[int(row["k"])],
                            "session_count": _scale_count(row["session_count"], sample_stride),
                        }
                        for row in dur_rows
                    ]
                    if want_overview:
                        duration_count = sum(int(row.get("positive_duration_count") or 0) for row in dur_rows)
                        if duration_count > 0:
                            duration_sum = sum(float(row.get("positive_duration_sum") or 0.0) for row in dur_rows)
                            out["_avg_duration"] = duration_sum / duration_count
                        else:
                            out["_avg_duration"] = None
                return out

            tasks.append(("sessions_and_breakdowns", _run_sessions_and_breakdowns))
        else:
            session_breakdown_sql = (
                f"/* cmcd:session_breakdowns */ {branches[0]}"
                if len(branches) == 1
                else f"/* cmcd:session_breakdowns */ SELECT {outer_cols} FROM ({' UNION ALL '.join(branches)})"
            )

            def _run_session_breakdowns() -> dict[str, Any]:
                return {"_session_breakdown_rows": execute(session_breakdown_sql, params)}

            tasks.append(("session_breakdowns", _run_session_breakdowns))
    elif sess_dims:
        if req_content:
            sess_bd_events = _ev("sid_h", "ot", "bs", "cid", "br", "bl")
            single_sess_branch = (
                f"SELECT {breakdown_cols} FROM (SELECT 'content' AS kind, cid AS k, toUInt64(count()) AS session_count, "
                "toUInt64(0) AS request_count, "
                "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                "toNullable(sumIf(avg_br * br_reqs, avg_br IS NOT NULL) / nullIf(sumIf(br_reqs, avg_br IS NOT NULL), 0)) AS avg_br, "
                "toNullable(sumIf(avg_br_all * br_reqs_all, avg_br_all IS NOT NULL) / nullIf(sumIf(br_reqs_all, avg_br_all IS NOT NULL), 0)) AS avg_br_all, "
                "toNullable(sumIf(avg_bl * bl_reqs, avg_bl IS NOT NULL) / nullIf(sumIf(bl_reqs, avg_bl IS NOT NULL), 0)) AS avg_bl, "
                "toNullable(sumIf(avg_bl_all * bl_reqs_all, avg_bl_all IS NOT NULL) / nullIf(sumIf(bl_reqs_all, avg_bl_all IS NOT NULL), 0)) AS avg_bl_all, "
                "CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all FROM ("
                "SELECT cid, sid_h, max(if(bs = 1, 1, 0)) AS had_rebuffer, "
                f"avgIf(br, {_VIDEO}) AS avg_br, countIf({_VIDEO} AND br IS NOT NULL) AS br_reqs, "
                "avg(br) AS avg_br_all, countIf(br IS NOT NULL) AS br_reqs_all, "
                f"avgIf(bl, {_VIDEO}) AS avg_bl, countIf({_VIDEO} AND bl IS NOT NULL) AS bl_reqs, "
                "avg(bl) AS avg_bl_all, countIf(bl IS NOT NULL) AS bl_reqs_all "
                "FROM events WHERE cid != '' GROUP BY cid, sid_h) "
                "GROUP BY cid ORDER BY session_count DESC, k LIMIT {top_n:UInt32})"
            )
        elif req_country:
            sess_bd_events = _ev("sid_h", "ot", "bs", "country", "mtp")
            single_sess_branch = (
                f"SELECT {breakdown_cols} FROM (SELECT 'country' AS kind, country AS k, toUInt64(count()) AS session_count, "
                "toUInt64(0) AS request_count, "
                "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                "CAST(NULL, 'Nullable(Float64)') AS avg_br, CAST(NULL, 'Nullable(Float64)') AS avg_br_all, "
                "CAST(NULL, 'Nullable(Float64)') AS avg_bl, CAST(NULL, 'Nullable(Float64)') AS avg_bl_all, "
                "toNullable(sumIf(median_mtp * mtp_reqs, median_mtp IS NOT NULL) / nullIf(sumIf(mtp_reqs, median_mtp IS NOT NULL), 0)) AS median_mtp, "
                "toNullable(sumIf(median_mtp_all * mtp_reqs_all, median_mtp_all IS NOT NULL) / nullIf(sumIf(mtp_reqs_all, median_mtp_all IS NOT NULL), 0)) AS median_mtp_all FROM ("
                "SELECT country, sid_h, max(if(bs = 1, 1, 0)) AS had_rebuffer, "
                f"quantileTDigestIf(0.5)(mtp, {_VIDEO}) AS median_mtp, countIf({_VIDEO} AND mtp IS NOT NULL) AS mtp_reqs, "
                "quantileTDigest(0.5)(mtp) AS median_mtp_all, countIf(mtp IS NOT NULL) AS mtp_reqs_all "
                "FROM events WHERE country != '' GROUP BY country, sid_h) "
                "GROUP BY country ORDER BY session_count DESC, k LIMIT {top_n:UInt32})"
            )
        else:
            sess_bd_events = _ev("sid_h", "ot", "bs", "asn", "br", "bl")
            single_sess_branch = (
                f"SELECT {breakdown_cols} FROM (SELECT 'asn' AS kind, toString(asn) AS k, toUInt64(count()) AS session_count, "
                "toUInt64(0) AS request_count, "
                "toNullable(sum(had_rebuffer) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                "toNullable(sumIf(avg_br * br_reqs, avg_br IS NOT NULL) / nullIf(sumIf(br_reqs, avg_br IS NOT NULL), 0)) AS avg_br, "
                "toNullable(sumIf(avg_br_all * br_reqs_all, avg_br_all IS NOT NULL) / nullIf(sumIf(br_reqs_all, avg_br_all IS NOT NULL), 0)) AS avg_br_all, "
                "toNullable(sumIf(avg_bl * bl_reqs, avg_bl IS NOT NULL) / nullIf(sumIf(bl_reqs, avg_bl IS NOT NULL), 0)) AS avg_bl, "
                "toNullable(sumIf(avg_bl_all * bl_reqs_all, avg_bl_all IS NOT NULL) / nullIf(sumIf(bl_reqs_all, avg_bl_all IS NOT NULL), 0)) AS avg_bl_all, "
                "CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all FROM ("
                "SELECT asn, sid_h, max(if(bs = 1, 1, 0)) AS had_rebuffer, "
                f"avgIf(br, {_VIDEO}) AS avg_br, countIf({_VIDEO} AND br IS NOT NULL) AS br_reqs, "
                "avg(br) AS avg_br_all, countIf(br IS NOT NULL) AS br_reqs_all, "
                f"avgIf(bl, {_VIDEO}) AS avg_bl, countIf({_VIDEO} AND bl IS NOT NULL) AS bl_reqs, "
                "avg(bl) AS avg_bl_all, countIf(bl IS NOT NULL) AS bl_reqs_all "
                "FROM events WHERE asn IS NOT NULL GROUP BY asn, sid_h) "
                "GROUP BY asn ORDER BY session_count DESC, k LIMIT {top_n:UInt32})"
            )

        def _run_session_breakdowns() -> dict[str, Any]:
            sql = f"/* cmcd:session_breakdowns */ WITH events AS ({sess_bd_events}) {single_sess_branch}"
            return {"_session_breakdown_rows": execute(sql, params)}

        tasks.append(("session_breakdowns", _run_session_breakdowns))

    flat_event_cols: list[str] = []
    flat_sid_col = "sid_h" if live_ch else "sid"
    if req_sf or req_ladder or req_st:
        flat_event_cols.append(flat_sid_col)
    if req_ot or req_ladder:
        flat_event_cols.append("ot")
    if req_sf:
        flat_event_cols.append("sf")
    if req_st:
        flat_event_cols.append("st")
    if req_ladder:
        flat_event_cols.extend(["br", "bs"])
    flat_sql: str | None = None
    if len(flat_dims) >= 2:
        flat_gsets = ", ".join(f"({col})" for _, col in flat_dims)
        flat_kind_cases = ", ".join(f"grouping({col}) = 0, '{kind}'" for kind, col in flat_dims)
        flat_k_cases = ", ".join(f"grouping({col}) = 0, {col}" for _, col in flat_dims)
        sess_cases: list[str] = []
        for kind, col in flat_dims:
            if kind == "ot":
                sess_cases.append(f"grouping({col}) = 0, toUInt64(count())")
            elif kind == "sf":
                sess_cases.append(f"grouping({col}) = 0, toUInt64(uniqExact({flat_sid_col}))")
            elif live_ch:
                sess_cases.append(f"grouping({col}) = 0, toUInt64(uniqExact(sid_h))")
            else:
                sess_cases.append(f"grouping({col}) = 0, toUInt64(uniqExactIf(sid, sid != ''))")
        reb_expr = (
            "if(grouping(ladder_k) = 0, toNullable(countIf(bs = 1) * 100.0 / nullIf(count(), 0)), CAST(NULL, 'Nullable(Float64)')) AS rebuffer_rate, "
            if req_ladder
            else "CAST(NULL, 'Nullable(Float64)') AS rebuffer_rate, "
        )
        br_expr = (
            "if(grouping(ladder_k) = 0, toNullable(avg(br)), CAST(NULL, 'Nullable(Float64)')) AS avg_br, "
            if req_ladder
            else "CAST(NULL, 'Nullable(Float64)') AS avg_br, "
        )
        if live_ch:
            ladder_col = (
                f", if(br IS NOT NULL AND br > 0 AND (({_VIDEO}) OR ot = ''), "
                f"if({_VIDEO}, "
                "multiIf(br < 1000, '1', br < 2500, '2', br < 5000, '3', br < 10000, '4', '5'), "
                "multiIf(br < 1000, 'all:1', br < 2500, 'all:2', br < 5000, 'all:3', br < 10000, 'all:4', 'all:5')"
                "), '') AS ladder_k"
                if req_ladder
                else ""
            )
        else:
            tier_expr = "toString(multiIf(br < 1000, 1, br < 2500, 2, br < 5000, 3, br < 10000, 4, 5))"
            ladder_col = (
                f", if(br IS NOT NULL AND br > 0 AND (({_VIDEO}) OR ot = ''), "
                f"if({_VIDEO}, {tier_expr}, concat('all:', {tier_expr})), '') AS ladder_k"
                if req_ladder
                else ""
            )
        flat_from = f"(SELECT {', '.join(flat_event_cols)}{ladder_col} FROM events)" if req_ladder else "events"
        flat_sql = (
            f"SELECT multiIf({flat_kind_cases}, '') AS kind, multiIf({flat_k_cases}, '') AS k, "
            f"multiIf({', '.join(sess_cases)}, toUInt64(0)) AS session_count, "
            f"toUInt64(count()) AS request_count, {reb_expr}{br_expr}"
            "CAST(NULL, 'Nullable(Float64)') AS avg_br_all, "
            "CAST(NULL, 'Nullable(Float64)') AS avg_bl, CAST(NULL, 'Nullable(Float64)') AS avg_bl_all, "
            "CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all "
            f"FROM {flat_from} "
            f"GROUP BY GROUPING SETS ({flat_gsets}) HAVING k != ''"
        )
    else:
        null_extras = (
            "CAST(NULL, 'Nullable(Float64)') AS avg_br_all, "
            "CAST(NULL, 'Nullable(Float64)') AS avg_bl, CAST(NULL, 'Nullable(Float64)') AS avg_bl_all, "
            "CAST(NULL, 'Nullable(Float64)') AS median_mtp, CAST(NULL, 'Nullable(Float64)') AS median_mtp_all"
        )
        uniq_sid = "uniqExact(sid_h)" if live_ch else "uniqExactIf(sid, sid != '')"
        if req_ot:
            flat_sql = (
                "SELECT 'ot' AS kind, ot AS k, toUInt64(count()) AS session_count, toUInt64(count()) AS request_count, "
                "CAST(NULL, 'Nullable(Float64)') AS rebuffer_rate, CAST(NULL, 'Nullable(Float64)') AS avg_br, "
                f"{null_extras} FROM events WHERE ot != '' GROUP BY ot"
            )
        elif req_sf:
            flat_sql = (
                f"SELECT 'sf' AS kind, sf AS k, toUInt64(uniqExact({flat_sid_col})) AS session_count, toUInt64(count()) AS request_count, "
                "CAST(NULL, 'Nullable(Float64)') AS rebuffer_rate, CAST(NULL, 'Nullable(Float64)') AS avg_br, "
                f"{null_extras} FROM events WHERE sf != '' GROUP BY sf"
            )
        elif req_ladder:
            tier_expr = "toString(multiIf(br < 1000, 1, br < 2500, 2, br < 5000, 3, br < 10000, 4, 5))"
            flat_sql = (
                "SELECT 'ladder' AS kind, "
                f"if({_VIDEO}, {tier_expr}, concat('all:', {tier_expr})) AS k, "
                f"toUInt64({uniq_sid}) AS session_count, toUInt64(count()) AS request_count, "
                "toNullable(countIf(bs = 1) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"toNullable(avg(br)) AS avg_br, {null_extras} "
                f"FROM events WHERE (({_VIDEO}) OR ot = '') AND br IS NOT NULL AND br > 0 GROUP BY k"
            )
        elif req_st:
            flat_sql = (
                f"SELECT 'st' AS kind, st AS k, toUInt64({uniq_sid}) AS session_count, "
                "toUInt64(count()) AS request_count, "
                "CAST(NULL, 'Nullable(Float64)') AS rebuffer_rate, CAST(NULL, 'Nullable(Float64)') AS avg_br, "
                f"{null_extras} FROM events WHERE st != '' GROUP BY st"
            )
    if flat_sql is not None and not fold_breakdowns_into_ts:
        flat_events = _ev(*flat_event_cols)

        def _run_breakdowns() -> dict[str, Any]:
            sql = f"/* cmcd:breakdowns */ WITH events AS ({flat_events}) {flat_sql}"
            return {"_breakdown_rows": execute(sql, params)}

        tasks.append(("breakdowns", _run_breakdowns))

    raw_results: dict[str, Any] = {}
    parallel_out = trace.run_parallel(
        tasks,
        source="projected_fact",
        activity=lambda key: "overhead" if key == "probe" else "compute",
        max_workers=8,
    )
    for d in parallel_out.values():
        raw_results.update(d)

    probe = raw_results.pop("_probe", {})
    if not int(probe.get("events") or 0):
        if sample_stride > 1:
            return _cmcd_aggregates_compute(
                service, req, start_time, end_time, sections, mask_ips, allow_sampling=False
            )
        return empty_cmcd_aggregates(available=cmcd_available, section_timings=trace.timings())

    sessions_known = not int(probe.get("missing_sid") or 0)
    if sample_stride > 1:
        sampled_sessions = int(probe.get("sessions") or 0) if probe.get("sessions") is not None else None
        peak_sampled_viewers: int | None = None
        if "_ts_rows" in raw_results and req_ts["sessions_ts"]:
            peak_sampled_viewers = max(
                (int(row.get("concurrent_sessions") or 0) for row in raw_results["_ts_rows"]),
                default=0,
            )
        elif "_peak_viewers" in raw_results:
            peak_sampled_viewers = int(raw_results["_peak_viewers"] or 0)
        if (
            not sessions_known
            or (sampled_sessions is not None and sampled_sessions < _SPARSE_SAMPLED_SESSIONS_FLOOR)
            or (peak_sampled_viewers is not None and peak_sampled_viewers < _SPARSE_SAMPLED_PEAK_VIEWERS_FLOOR)
        ):
            return _cmcd_aggregates_compute(
                service, req, start_time, end_time, sections, mask_ips, allow_sampling=False
            )

    has = {
        key: bool(int(probe.get(f"has_{key}") or 0))
        for key in ("bl", "br", "bs", "mtp", "ot", "sf", "st", "su", "tb", "cid")
    }
    # cmcd_bs is a sparse flag (1/true only on starvation, empty/NULL otherwise), so buffer-length
    # telemetry proves starvation tracking is active even in healthy windows with zero starvations.
    has_bs_effective = has["bs"] or has["bl"]
    has_country = bool(int(probe.get("has_country") or 0))
    has_asn = bool(int(probe.get("has_asn") or 0))
    has_video_filter = has["ot"]
    approx_note = "Throughput percentiles use approximate quantiles."
    if sample_stride > 1:
        approx_note += f" Session counts are sampled at 1/{sample_stride} and scaled."
    result: dict[str, Any] = {
        "available": cmcd_available,
        "has_data": True,
        "_approx": True,
        "_approx_note": approx_note,
    }
    overview_extras: dict[str, Any] = {
        k: raw_results[f"_{k}"] for k in ("peak_viewers", "avg_duration") if f"_{k}" in raw_results
    }
    if "peak_viewers" in overview_extras and sample_stride > 1:
        overview_extras["peak_viewers"] = _scale_count(overview_extras["peak_viewers"], sample_stride)

    if "_ts_rows" in raw_results:
        ts_rows = raw_results["_ts_rows"]
        by_bucket = {str(row["bucket"]): row for row in ts_rows}

        def _pick_ts(row: dict[str, Any], base_col: str) -> Any:
            if not has_video_filter and f"{base_col}_all" in row:
                return row.get(f"{base_col}_all")
            return row.get(base_col)

        def padded(field_map: dict[str, tuple[str, Any, bool]], default: dict[str, Any]) -> list[dict[str, Any]]:
            return _pad(
                start,
                end,
                int(req.bucket_seconds),
                {
                    bucket: {
                        out: (
                            convert(_pick_ts(row, src) if video_gated else row.get(src))
                            if (out != "starvation_rate" or has_bs_effective)
                            else None
                        )
                        for out, (src, convert, video_gated) in field_map.items()
                    }
                    for bucket, row in by_bucket.items()
                },
                default,
            )

        if req_ts["sessions_ts"] and want_overview:
            overview_extras["peak_viewers"] = _scale_count(
                max(
                    (int(row.get("concurrent_sessions") or 0) for row in ts_rows),
                    default=0,
                ),
                sample_stride,
            )
        if req_ts["sessions_ts"] and sessions_known:
            raw_new_sessions = raw_results.get("_new_sessions", {})
            if sample_stride > 1:
                scaled_ts_rows = [
                    {**row, "concurrent_sessions": _scale_count(row.get("concurrent_sessions"), sample_stride)}
                    for row in ts_rows
                ]
                new_sessions = {k: _scale_count(v, sample_stride) for k, v in raw_new_sessions.items()}
            else:
                scaled_ts_rows = ts_rows
                new_sessions = raw_new_sessions
            sessions_map = _sessions_ts(scaled_ts_rows, new_sessions)
            if not has_bs_effective:
                for entry in sessions_map.values():
                    entry["rebuffer_session_pct"] = None
            result["sessions_ts"] = _pad(
                start,
                end,
                int(req.bucket_seconds),
                sessions_map,
                CMCD_TS_DEFAULTS["sessions_ts"],
            )
        if req_ts["buffer_health_ts"] and has["bl"]:
            result["buffer_health_ts"] = padded(
                {
                    "p50_buffer": ("p50_buffer", _round, True),
                    "p95_buffer": ("p95_buffer", _round, True),
                    "starvation_rate": ("starvation_rate", _round, False),
                },
                CMCD_TS_DEFAULTS["buffer_health_ts"],
            )
        if req_ts["bitrate_ts"] and has["br"]:
            result["bitrate_ts"] = padded(
                {
                    "avg_bitrate": ("avg_bitrate", _round, True),
                    "utilization_ratio": ("utilization_ratio", _round, True),
                },
                CMCD_TS_DEFAULTS["bitrate_ts"],
            )
        if req_ts["throughput_ts"] and has["mtp"]:
            result["throughput_ts"] = padded(
                {
                    "p50": ("p50_throughput", _round, True),
                    "p95": ("p95_throughput", _round, True),
                    "p99": ("p99_throughput", _round, True),
                },
                CMCD_TS_DEFAULTS["throughput_ts"],
            )
        if req_ts["startup_ts"] and has["su"]:
            result["startup_ts"] = padded(
                {"startup_ratio": ("startup_ratio", _round, False)},
                CMCD_TS_DEFAULTS["startup_ts"],
            )

    if sessions_known and "session_duration_dist" in raw_results:
        result["session_duration_dist"] = raw_results["session_duration_dist"]

    if "_session_breakdown_rows" in raw_results or "_breakdown_rows" in raw_results:
        by_kind: dict[str, list[dict[str, Any]]] = {}
        for row in [
            *(raw_results.get("_session_breakdown_rows") or []),
            *(raw_results.get("_breakdown_rows") or []),
        ]:
            by_kind.setdefault(str(row.get("kind") or ""), []).append(row)

        def _pick_bd(row: dict[str, Any], col: str) -> Any:
            if not has_video_filter and f"{col}_all" in row:
                return row.get(f"{col}_all")
            return row.get(col)

        if req_content and has["cid"]:
            c_rows = sorted(
                by_kind.get("content", []),
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["top_content"] = [
                {
                    "content_id": row["k"],
                    "session_count": _scale_count(row["session_count"], sample_stride) if sessions_known else None,
                    "rebuffer_rate": _round(row.get("rebuffer_rate")) if sessions_known and has_bs_effective else None,
                    "avg_bitrate": _round(_pick_bd(row, "avg_br")),
                    "avg_buffer_length": _round(_pick_bd(row, "avg_bl")),
                }
                for row in c_rows
            ]
        if req_country and has_country and has_bs_effective and sessions_known:
            co_rows = sorted(
                by_kind.get("country", []),
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["rebuffer_by_country"] = [
                {
                    "country": row["k"],
                    "rebuffer_rate": _round(row.get("rebuffer_rate")),
                    "session_count": _scale_count(row["session_count"], sample_stride),
                    "median_throughput": _round(_pick_bd(row, "median_mtp")),
                }
                for row in co_rows
            ]
        if req_asn and has_asn and has_bs_effective and sessions_known:
            a_rows = sorted(
                by_kind.get("asn", []),
                key=lambda r: (-int(r["session_count"]), int(r["k"])),
            )
            result["rebuffer_by_asn"] = [
                {
                    "asn": int(row["k"]),
                    "label": "",
                    "rebuffer_rate": _round(row.get("rebuffer_rate")),
                    "session_count": _scale_count(row["session_count"], sample_stride),
                    "avg_bitrate": _round(_pick_bd(row, "avg_br")),
                    "avg_buffer_length": _round(_pick_bd(row, "avg_bl")),
                }
                for row in a_rows
            ]
        if req_ot and has["ot"]:
            ot_rows = sorted(
                by_kind.get("ot", []),
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["object_type_dist"] = [
                {"object_type": row["k"], "request_count": _scale_count(row["session_count"], sample_stride)}
                for row in ot_rows
            ]
        if req_sf and has["sf"] and sessions_known:
            sf_rows = sorted(
                by_kind.get("sf", []),
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["streaming_format_dist"] = [
                {"streaming_format": row["k"], "session_count": _scale_count(row["session_count"], sample_stride)}
                for row in sf_rows
            ]
        if req_ladder and has["br"]:
            all_ladder = by_kind.get("ladder", [])
            if has_video_filter:
                filtered_ladder = [r for r in all_ladder if not str(r["k"]).startswith("all:")]
            else:
                pref_all = [r for r in all_ladder if str(r["k"]).startswith("all:")]
                filtered_ladder = pref_all if pref_all else all_ladder
            ladder_rows = sorted(
                filtered_ladder,
                key=lambda r: int(str(r["k"]).removeprefix("all:")),
            )
            result["bitrate_ladder"] = [
                {
                    "tier": _BITRATE_LADDER_TIERS[int(str(row["k"]).removeprefix("all:"))],
                    "request_count": _scale_count(row.get("request_count") or 0, sample_stride),
                    "session_count": _scale_count(row["session_count"], sample_stride) if sessions_known else None,
                    "avg_bitrate": _round(row.get("avg_br")),
                    "rebuffer_rate": _round(row.get("rebuffer_rate")) if has_bs_effective else None,
                }
                for row in ladder_rows
                if int(str(row["k"]).removeprefix("all:")) in _BITRATE_LADDER_TIERS
            ]
        if req_st and has["st"]:
            st_rows = sorted(
                by_kind.get("st", []),
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["stream_type_dist"] = [
                {
                    "stream_type": row["k"],
                    "session_count": _scale_count(row["session_count"], sample_stride) if sessions_known else None,
                    "request_count": _scale_count(row.get("request_count") or 0, sample_stride),
                }
                for row in st_rows
            ]

    if want_overview:
        raw_sessions = int(probe["sessions"] or 0)
        rebuffer_sessions = int(probe.get("rebuffer_sessions") or 0)
        rebuffer_rate = (rebuffer_sessions * 100.0 / raw_sessions) if raw_sessions > 0 else None
        active_sessions = _scale_count(raw_sessions, sample_stride)
        avg_duration = overview_extras.get("avg_duration")
        result["overview"] = {
            "active_sessions": active_sessions if sessions_known else None,
            "rebuffer_rate": _round(rebuffer_rate) if sessions_known and has_bs_effective else None,
            "avg_bitrate": _round(probe.get("avg_br_v" if has_video_filter else "avg_br_all")) if has["br"] else None,
            "avg_buffer_length": (
                _round(probe.get("avg_bl_v" if has_video_filter else "avg_bl_all")) if has["bl"] else None
            ),
            "median_throughput": (
                _round(probe.get("med_mtp_v" if has_video_filter else "med_mtp_all")) if has["mtp"] else None
            ),
            "peak_viewers": int(overview_extras.get("peak_viewers") or 0) if sessions_known else None,
            "avg_session_duration": int(round(float(avg_duration)))
            if sessions_known and avg_duration is not None
            else None,
        }
    if "rebuffer_by_asn" in result:

        def _label_asns() -> None:
            enrich_asn_rows(
                result["rebuffer_by_asn"],
                service.service_id,
                asn_key="asn",
                name_lookup=_asn_names,
            )

        trace.run("asn_labels", _label_asns, activity="overhead")
    result["section_timings"] = trace.timings()
    return result


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "cmcd", sys.modules[__name__])
