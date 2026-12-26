"""Minute-rollup reader for high-scale CMCD aggregates."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime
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
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.models.analytics import CmcdRequest
from backend.repositories.utils.response_cache import client_cache_token, register_service_cache_invalidator
from backend.repositories.utils.response_shaping import CMCD_TS_DEFAULTS, enrich_asn_rows
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

CMCD_ROLLUP_SEMANTIC_VERSION = 1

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
_visibility_cache: BoundedTTLCache[tuple[Any, ...], bool] = BoundedTTLCache(
    maxsize=256,
    ttl_seconds=_VISIBILITY_CACHE_TTL_S,
    name="cmcd_rollup_visibility",
)
CacheRegistry.register("high_scale.cmcd_rollup._visibility_cache", _visibility_cache)


def _invalidate_visibility_cache(service_id: str) -> int:
    if not service_id:
        count = len(_visibility_cache)
        _visibility_cache.clear()
        return count
    removed = 0
    for key, _ in _visibility_cache.items():
        if key and key[0] == service_id and _visibility_cache.delete(key):
            removed += 1
    return removed


register_service_cache_invalidator(_invalidate_visibility_cache, on_ingest=True)


def _hist_mids_sql(col: str) -> str:
    return f"arrayMap(k -> if(k = 0, 0.0, 100.0 * pow(600000.0, (toFloat64(k) - 256.0 + 0.5) / 672.0)), mapKeys({col}))"


def _rollup_where(domain: str, *, sem_ver_filter: bool = True) -> str:
    clauses = [
        "service_id={service_id:String}",
        "publication_state='visible'",
        visible_rollup_publication_fence_sql(domain),
        "bucket_start >= {start:DateTime64(3)}",
        "bucket_start < {end:DateTime64(3)}",
    ]
    if sem_ver_filter:
        clauses.append("semantic_version = {sem_ver:UInt8}")
    return " AND ".join(clauses)


def _unfenced_exists_sql(table: str, domain: str) -> str:
    fence = visible_rollup_publication_fence_sql(domain)
    return (
        f"(SELECT count() FROM (SELECT 1 FROM {table} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {start:DateTime64(3)} "
        "AND bucket_start < {end:DateTime64(3)} "
        f"AND NOT (publication_state='visible' AND {fence}) LIMIT 1))"
    )


def _coverage_sql(*, include_visibility: bool = True) -> str:
    sum_where = _rollup_where("cmcd_summary", sem_ver_filter=False)
    dim_where = _rollup_where("cmcd_dims", sem_ver_filter=False)
    sess_where = _rollup_where("cmcd_session_minute", sem_ver_filter=False)
    agg_table = request_aggregates_read_table()
    agg_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    )
    select_cols = [
        "sum(m_events) AS events",
        "groupBitOr(m_pres) AS presence_bits",
        "countIf(has_sum = 0 AND (has_dim = 1 OR has_sess = 1)) AS orphan_minutes",
        "countIf(has_agg = 1 AND has_sum = 0) AS uncovered_minutes",
        "sum(m_bad_ver) AS bad_ver",
        (
            "countIf("
            "has_sum = 1 "
            "AND (bitAnd(m_pres, {dims_mask:UInt32}) != 0 OR m_ot_empty_br_sum > 0) "
            "AND has_dim = 0"
            ") AS missing_dim_minutes"
        ),
        (
            "countIf("
            "has_sum = 1 "
            "AND m_events > 0 "
            "AND bitAnd(m_pres, {missing_sid_bit:UInt32}) = 0 "
            "AND has_sess = 0"
            ") AS missing_session_minutes"
        ),
    ]
    if include_visibility:
        select_cols.extend(
            [
                f"{_unfenced_exists_sql(CMCD_SUMMARY_TABLE, 'cmcd_summary')} AS s_unfenced",
                f"{_unfenced_exists_sql(CMCD_DIMS_TABLE, 'cmcd_dims')} AS d_unfenced",
                f"{_unfenced_exists_sql(CMCD_SESSION_MINUTE_TABLE, 'cmcd_session_minute')} AS m_unfenced",
            ]
        )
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
                sum(bad_ver) AS m_bad_ver
            FROM (
                SELECT
                    bucket_start,
                    sum(events) AS ev,
                    groupBitOr(presence_bits) AS pres,
                    sumIf(br_sum, ot = '') AS ot_empty_br_sum,
                    toUInt8(1) AS has_sum,
                    toUInt8(0) AS has_dim,
                    toUInt8(0) AS has_sess,
                    toUInt8(0) AS has_agg,
                    countIf(semantic_version != {{sem_ver:UInt8}}) AS bad_ver
                FROM {CMCD_SUMMARY_TABLE}
                WHERE {sum_where}
                GROUP BY bucket_start
                UNION ALL
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(1), toUInt8(0), toUInt8(0),
                    countIf(semantic_version != {{sem_ver:UInt8}})
                FROM {CMCD_DIMS_TABLE}
                WHERE {dim_where}
                GROUP BY bucket_start
                UNION ALL
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(1), toUInt8(0),
                    countIf(semantic_version != {{sem_ver:UInt8}})
                FROM {CMCD_SESSION_MINUTE_TABLE}
                WHERE {sess_where}
                GROUP BY bucket_start
                UNION ALL
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(0), toUInt8(1),
                    toUInt64(0)
                FROM {agg_table}
                WHERE {agg_where} AND dimension = 'status'
                GROUP BY bucket_start
            )
            GROUP BY bucket_start
        )
    """


def _safe_ratio(num: Any, den: Any) -> float | None:
    count = int(den or 0)
    if count <= 0:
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
    # Partial edge minutes fall back to raw because raw hashes sid with cityHash64 while
    # cmcd_session_minute uses blake2b_64_be, so cross-minute session dedup cannot stitch safely.
    if start.second or start.microsecond or end.second or end.microsecond:
        return "unaligned_window"
    if bucket_seconds < 60 or bucket_seconds % 60 != 0:
        return "invalid_bucket_seconds"
    return None


def _eligible_window(start: datetime, end: datetime, bucket_seconds: int) -> bool:
    return _ineligible_window_reason(start, end, bucket_seconds) is None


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
    raw_sections: Iterable[str] = (),
) -> None:
    logger.info(
        "cmcd_rollup service=%s reason=%s window=%s..%s bucket_seconds=%d failed=%s "
        "events=%s presence_bits=%s s_unfenced=%s d_unfenced=%s m_unfenced=%s "
        "orphan_minutes=%s uncovered_minutes=%s bad_ver=%s "
        "missing_dim_minutes=%s missing_session_minutes=%s raw_sections=%s",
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
) -> dict[str, Any] | None:
    """Serve unfiltered, minute-aligned CMCD aggregates from rollups, or return ``None`` to fall back."""
    bucket_seconds = int(req.bucket_seconds)
    ineligible_reason = _ineligible_window_reason(start, end, bucket_seconds)
    if ineligible_reason is not None:
        _log_cmcd_rollup(
            service.service_id,
            ineligible_reason,
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=[ineligible_reason],
        )
        return None

    execute = service.client.execute
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start": start,
        "end": end,
        "bucket_seconds": bucket_seconds,
        "top_n": int(req.top_n),
        "sem_ver": CMCD_ROLLUP_SEMANTIC_VERSION,
        "dims_mask": _DIMS_REQUIRED_MASK,
        "missing_sid_bit": PRES_MISSING_SID,
    }
    vis_key = (
        service.service_id,
        client_cache_token(service.client),
        normalize_cache_bound(start),
        normalize_cache_bound(end),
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
    include_visibility = cached_vis is None
    cov_rows = trace.run(
        "rollup_coverage",
        lambda: execute(_coverage_sql(include_visibility=include_visibility), params),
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
    if include_visibility:
        failed_vis = [k for k in ("s_unfenced", "d_unfenced", "m_unfenced") if int(cov.get(k) or 0) != 0]
        vis_clean = not failed_vis
        _visibility_cache[vis_key] = vis_clean
        if not vis_clean:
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
    if failed_cov:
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
    if req_ladder and has["br"]:
        dim_names.append("'ladder'")
    if req_st and has["st"]:
        dim_names.append("'st'")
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
            raw_sections=["top_content"],
        )

    sum_where = _rollup_where("cmcd_summary")
    dim_where = _rollup_where("cmcd_dims")
    sess_where = _rollup_where("cmcd_session_minute")

    tasks: list[tuple[str, Callable[[], dict[str, Any]]]] = []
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
                "sumIf(br_sum, ot = 'v') AS br_sum_v",
                "sumIf(br_cnt, ot = 'v') AS br_cnt_v",
                "sumIf(bl_sum, ot = 'v') AS bl_sum_v",
                "sumIf(bl_cnt, ot = 'v') AS bl_cnt_v",
                "sumIf(util_sum, ot = 'v') AS util_sum_v",
                "sumIf(util_cnt, ot = 'v') AS util_cnt_v",
            ]
        else:
            sel += [
                "sum(br_sum) AS br_sum_all",
                "sum(br_cnt) AS br_cnt_all",
                "sum(bl_sum) AS bl_sum_all",
                "sum(bl_cnt) AS bl_cnt_all",
                "sum(util_sum) AS util_sum_all",
                "sum(util_cnt) AS util_cnt_all",
            ]
        if req_ts["buffer_health_ts"] and has["bl"]:
            bl_mids = _hist_mids_sql("bl_hist")
            if has_video_filter:
                sel.append(
                    f"quantilesTDigestWeightedArrayIf(0.5, 0.95)({bl_mids}, mapValues(bl_hist), ot = 'v') AS _bl_q"
                )
            else:
                sel.append(f"quantilesTDigestWeightedArray(0.5, 0.95)({bl_mids}, mapValues(bl_hist)) AS _bl_q_all")
        if req_ts["throughput_ts"] and has["mtp"]:
            mtp_mids = _hist_mids_sql("mtp_hist")
            if has_video_filter:
                sel.append(
                    f"quantilesTDigestWeightedArrayIf(0.5, 0.95, 0.99)({mtp_mids}, mapValues(mtp_hist), ot = 'v') AS _mtp_q"
                )
            else:
                sel.append(
                    f"quantilesTDigestWeightedArray(0.5, 0.95, 0.99)({mtp_mids}, mapValues(mtp_hist)) AS _mtp_q_all"
                )
        elif want_overview and has["mtp"]:
            mtp_mids = _hist_mids_sql("mtp_hist")
            if has_video_filter:
                sel.append(
                    f"quantileTDigestWeightedArrayIf(0.5)({mtp_mids}, mapValues(mtp_hist), ot = 'v') AS _med_mtp_v"
                )
            else:
                sel.append(f"quantileTDigestWeightedArray(0.5)({mtp_mids}, mapValues(mtp_hist)) AS _med_mtp_all")
        if need_ts_group and want_overview:
            group_sql = "GROUP BY GROUPING SETS ((bucket_ts), ()) ORDER BY is_overall, bucket_ts"
        elif need_ts_group:
            group_sql = "GROUP BY bucket_ts ORDER BY bucket_ts"
        else:
            group_sql = ""
        summary_sql = (
            f"/* cmcd_rollup:summary */ SELECT {', '.join(sel)} FROM ("
            "SELECT toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
            "ot, events, bs_true_cnt, su_true_cnt, br_sum, br_cnt, bl_sum, bl_cnt, util_sum, util_cnt, bl_hist, mtp_hist "
            f"FROM {CMCD_SUMMARY_TABLE} WHERE {sum_where}) {group_sql}"
        )

        def _run_summary() -> dict[str, Any]:
            rows = execute(summary_sql, params)
            overall = next((r for r in rows if int(r.get("is_overall") or 0) == 1), {})
            ts_rows = [r for r in rows if int(r.get("is_overall") or 0) == 0] if need_ts_group else []
            return {"_summary_overall": overall, "_summary_ts": ts_rows}

        tasks.append(("summary", _run_summary))

    if dim_names:
        dims_sql = (
            "/* cmcd_rollup:dims */ SELECT dimension, value, "
            "sum(request_count) AS request_count, sum(bs_true_cnt) AS bs_true_cnt, "
            "sum(br_sum) AS br_sum, sum(br_cnt) AS br_cnt "
            f"FROM {CMCD_DIMS_TABLE} WHERE {dim_where} AND dimension IN ({', '.join(dim_names)}) "
            "GROUP BY dimension, value"
        )
        tasks.append(("dims", lambda: {"_dim_rows": execute(dims_sql, params)}))

    if sessions_known and (req_ts["sessions_ts"] or want_overview):
        if req_ts["sessions_ts"]:
            sess_ts_sql = (
                "/* cmcd_rollup:sessions_ts */ SELECT bucket_ts, toUInt64(count()) AS concurrent_sessions, "
                "toFloat64(sum(had_reb)) * 100.0 / nullIf(count(), 0) AS rebuffer_session_pct "
                "FROM (SELECT "
                "toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
                "sid_h, max(bs_true_cnt) > 0 AS had_reb "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} "
                "GROUP BY bucket_ts, sid_h) GROUP BY bucket_ts ORDER BY bucket_ts"
            )

            def _run_sessions_ts() -> dict[str, Any]:
                rows = execute(sess_ts_sql, params)
                return {
                    "_sess_ts": [{**r, "bucket": format_bucket_ts(r["bucket_ts"])} for r in rows],
                    "_peak_viewers": max((int(r.get("concurrent_sessions") or 0) for r in rows), default=0),
                }

        else:
            peak_sql = (
                "/* cmcd_rollup:overview_peak */ SELECT max(viewers) AS peak_viewers FROM ("
                "SELECT uniqExact(sid_h) AS viewers "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} "
                "GROUP BY toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)))"
            )

            def _run_sessions_ts() -> dict[str, Any]:
                rows = execute(peak_sql, params)
                return {"_peak_viewers": int((rows[0].get("peak_viewers") if rows else 0) or 0)}

        tasks.append(("sessions_ts", _run_sessions_ts))

    if sessions_known and (want_overview or req_ts["sessions_ts"] or want_duration_dist):
        life_branches: list[str] = []
        if want_overview:
            life_branches.append(
                "SELECT 'overall' AS kind, '' AS k, toUInt64(count()) AS session_count, "
                "toUInt64(sum(had_reb)) AS rebuffer_sessions, "
                "toFloat64(sumIf(duration, duration > 0)) AS pos_dur_sum, "
                "toUInt64(countIf(duration > 0)) AS pos_dur_cnt, "
                "toFloat64(sum(duration)) AS all_dur_sum, toUInt64(count()) AS all_dur_cnt FROM sess"
            )
        if req_ts["sessions_ts"]:
            life_branches.append(
                "SELECT 'new_sessions' AS kind, "
                "toString(toUnixTimestamp(toStartOfInterval(fromUnixTimestamp64Milli(sess_first_ts_ms), "
                "INTERVAL {bucket_seconds:UInt32} SECOND))) AS k, "
                "toUInt64(count()) AS session_count, toUInt64(0) AS rebuffer_sessions, "
                "toFloat64(0) AS pos_dur_sum, toUInt64(0) AS pos_dur_cnt, "
                "toFloat64(0) AS all_dur_sum, toUInt64(0) AS all_dur_cnt FROM sess GROUP BY k"
            )
        if want_duration_dist:
            life_branches.append(
                "SELECT 'duration' AS kind, "
                "toString(multiIf(duration < 30, 1, duration < 120, 2, duration < 300, 3, "
                "duration < 600, 4, duration < 1800, 5, duration < 3600, 6, 7)) AS k, "
                "toUInt64(count()) AS session_count, toUInt64(0) AS rebuffer_sessions, "
                "toFloat64(0) AS pos_dur_sum, toUInt64(0) AS pos_dur_cnt, "
                "toFloat64(sum(duration)) AS all_dur_sum, toUInt64(count()) AS all_dur_cnt FROM sess GROUP BY k"
            )
        life_sql = (
            "/* cmcd_rollup:sessions_life */ WITH sess AS ("
            "SELECT sid_h, min(first_ts_ms) AS sess_first_ts_ms, "
            "(max(last_ts_ms) - min(first_ts_ms)) / 1000.0 AS duration, "
            "max(bs_true_cnt) > 0 AS had_reb "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} GROUP BY sid_h) " + " UNION ALL ".join(life_branches)
        )

        def _run_sessions_life() -> dict[str, Any]:
            rows = execute(life_sql, params)
            out: dict[str, Any] = {}
            new_sessions: dict[str, int] = {}
            dur_rows: list[dict[str, Any]] = []
            for row in rows:
                kind = row.get("kind")
                if kind == "overall":
                    out["_sess_overall"] = row
                elif kind == "new_sessions":
                    new_sessions[format_bucket_ts(row["k"])] = int(row.get("session_count") or 0)
                elif kind == "duration":
                    dur_rows.append(row)
            if req_ts["sessions_ts"]:
                out["_new_sessions"] = new_sessions
            if want_duration_dist:
                dur_rows.sort(key=lambda r: int(r["k"]))
                out["session_duration_dist"] = [
                    {"duration_bucket": duration_buckets[int(r["k"])], "session_count": int(r["session_count"] or 0)}
                    for r in dur_rows
                ]
                out["_dur_rows"] = dur_rows
            return out

        tasks.append(("sessions_life", _run_sessions_life))

    if has_video_filter:
        br_sum_col, br_cnt_col, br_alias = "br_sum_v", "br_cnt_v", "avg_br"
        bl_sum_col, bl_cnt_col, bl_alias = "bl_sum_v", "bl_cnt_v", "avg_bl"
    else:
        br_sum_col, br_cnt_col, br_alias = "br_sum_all", "br_cnt_all", "avg_br_all"
        bl_sum_col, bl_cnt_col, bl_alias = "bl_sum_all", "bl_cnt_all", "avg_bl_all"

    if req_content and has["cid"]:
        if defer_top_content and raw_top_content_fn is not None:
            tasks.append(("top_content_raw", lambda: {"_top_content_raw": raw_top_content_fn(has_video_filter)}))
        else:
            content_sql = (
                "/* cmcd_rollup:top_content */ SELECT cid AS k, toUInt64(count()) AS session_count, "
                "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)) AS {br_alias}, "
                f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)) AS {bl_alias} "
                "FROM (SELECT cid, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
                f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
                f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND cid != '' "
                "GROUP BY cid, sid_h) GROUP BY cid ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
            )
            tasks.append(("top_content", lambda: {"_content_rows": execute(content_sql, params)}))

    if req_country and has_country and has_bs_effective and sessions_known:
        if has_video_filter:
            mtp_col, mtp_alias, req_alias = "mtp_hist_v", "median_mtp", "mtp_reqs"
        else:
            mtp_col, mtp_alias, req_alias = "mtp_hist_all", "median_mtp_all", "mtp_reqs_all"
        mtp_mids = _hist_mids_sql(mtp_col)
        country_sql = (
            "/* cmcd_rollup:rebuffer_by_country */ SELECT country AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"toNullable(sumIf({mtp_alias} * {req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})) "
            f"/ nullIf(sumIf({req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})), 0)) AS {mtp_alias} "
            "FROM (SELECT country, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
            f"quantileTDigestWeightedArray(0.5)({mtp_mids}, mapValues({mtp_col})) AS {mtp_alias}, "
            f"sum(arraySum(mapValues({mtp_col}))) AS {req_alias} "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND country != '' "
            "GROUP BY country, sid_h) GROUP BY country ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
        )
        tasks.append(("rebuffer_by_country", lambda: {"_country_rows": execute(country_sql, params)}))

    if req_asn and has_asn and has_bs_effective and sessions_known:
        asn_sql = (
            "/* cmcd_rollup:rebuffer_by_asn */ SELECT toString(asn) AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)) AS {br_alias}, "
            f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)) AS {bl_alias} "
            "FROM (SELECT asn, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
            f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
            f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND asn > 0 "
            "GROUP BY asn, sid_h) GROUP BY asn ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
        )
        tasks.append(("rebuffer_by_asn", lambda: {"_asn_rows": execute(asn_sql, params)}))

    need_sf_sess = req_sf and has["sf"] and sessions_known
    need_st_sess = req_st and has["st"] and sessions_known
    need_ladder_sess = req_ladder and has["br"] and sessions_known
    if need_sf_sess or need_st_sess or need_ladder_sess:
        sdim_branches: list[str] = []
        if need_sf_sess:
            sdim_branches.append(
                f"SELECT 'sf' AS kind, sf AS k, toUInt64(uniqExact(sid_h)) AS session_count "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND sf != '' GROUP BY sf"
            )
        if need_st_sess:
            sdim_branches.append(
                f"SELECT 'st' AS kind, st AS k, toUInt64(uniqExact(sid_h)) AS session_count "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND st != '' GROUP BY st"
            )
        if need_ladder_sess:
            tiers = sorted(bitrate_ladder_tiers)
            if tiers:
                agg_cols = []
                pair_exprs = []
                for idx, tier in enumerate(tiers):
                    bit = (1 << (tier - 1)) if has_video_filter else (1 << (tier + 4))
                    key = str(tier) if has_video_filter else f"all:{tier}"
                    agg_cols.append(f"toUInt64(uniqExactIf(sid_h, bitAnd(ladder_mask, {bit}) != 0)) AS _l{idx}")
                    pair_exprs.append(f"('{key}', _l{idx})")
                sdim_branches.append(
                    f"SELECT 'ladder' AS kind, pair.1 AS k, pair.2 AS session_count "
                    f"FROM (SELECT {', '.join(agg_cols)} "
                    f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where}) "
                    f"ARRAY JOIN [{', '.join(pair_exprs)}] AS pair"
                )
        if sdim_branches:
            sdim_sql = "/* cmcd_rollup:session_dims */ " + " UNION ALL ".join(sdim_branches)
            tasks.append(("session_dims", lambda: {"_sdim_rows": execute(sdim_sql, params)}))

    raw_results: dict[str, Any] = {}
    parallel_out = trace.run_parallel(
        tasks,
        source=lambda key: "projected_fact" if key == "top_content_raw" else "projection",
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

    sum_overall = raw_results.get("_summary_overall") or {}
    sum_ts_rows: list[dict[str, Any]] = raw_results.get("_summary_ts") or []
    by_sum_bucket = {format_bucket_ts(r["bucket_ts"]): r for r in sum_ts_rows}

    if req_ts["sessions_ts"] and sessions_known:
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
                        round_fn(int(row.get("bs_true_cnt") or 0) * 100.0 / int(row["events"]))
                        if has_bs_effective and int(row.get("events") or 0) > 0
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
                        round_fn(int(row.get("su_true_cnt") or 0) * 100.0 / int(row["events"]))
                        if int(row.get("events") or 0) > 0
                        else None
                    )
                }
                for bucket, row in by_sum_bucket.items()
            },
            CMCD_TS_DEFAULTS["startup_ts"],
        )

    if sessions_known and "session_duration_dist" in raw_results:
        result["session_duration_dist"] = raw_results["session_duration_dist"]

    def _pick(row: Mapping[str, Any], col: str) -> Any:
        return row.get(col) if has_video_filter else row.get(f"{col}_all")

    if req_content and has["cid"]:
        if defer_top_content:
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
    for row in raw_results.get("_dim_rows") or []:
        dim_by_kind.setdefault(str(row.get("dimension") or ""), []).append(row)
    sess_by_kind: dict[str, dict[str, int]] = {}
    for row in raw_results.get("_sdim_rows") or []:
        sess_by_kind.setdefault(str(row.get("kind") or ""), {})[str(row.get("k") or "")] = int(
            row.get("session_count") or 0
        )

    if req_ot and has["ot"]:
        ot_rows = sorted(
            dim_by_kind.get("ot", []),
            key=lambda r: (-int(r["request_count"] or 0), str(r["value"])),
        )
        result["object_type_dist"] = [
            {"object_type": row["value"], "request_count": int(row["request_count"] or 0)} for row in ot_rows
        ]

    if req_sf and has["sf"] and sessions_known:
        sf_items = sorted(sess_by_kind.get("sf", {}).items(), key=lambda kv: (-kv[1], kv[0]))
        result["streaming_format_dist"] = [{"streaming_format": key, "session_count": count} for key, count in sf_items]

    if req_ladder and has["br"]:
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
                "request_count": int(row.get("request_count") or 0),
                "session_count": ladder_sess.get(str(row["value"]), 0) if sessions_known else None,
                "avg_bitrate": round_fn(_safe_ratio(row.get("br_sum"), row.get("br_cnt"))),
                "rebuffer_rate": (
                    round_fn(int(row.get("bs_true_cnt") or 0) * 100.0 / int(row["request_count"]))
                    if has_bs_effective and int(row.get("request_count") or 0) > 0
                    else None
                ),
            }
            for row in ladder_rows
            if int(str(row["value"]).removeprefix("all:")) in bitrate_ladder_tiers
        ]

    if req_st and has["st"]:
        st_sess = sess_by_kind.get("st", {})
        st_rows = sorted(
            dim_by_kind.get("st", []),
            key=lambda r: (-(st_sess.get(str(r["value"]), 0) if sessions_known else 0), str(r["value"])),
        )
        result["stream_type_dist"] = [
            {
                "stream_type": row["value"],
                "session_count": st_sess.get(str(row["value"]), 0) if sessions_known else None,
                "request_count": int(row.get("request_count") or 0),
            }
            for row in st_rows
        ]

    if want_overview:
        sess_overall = raw_results.get("_sess_overall") or {}
        raw_sessions = int(sess_overall.get("session_count") or 0)
        rebuffer_sessions = int(sess_overall.get("rebuffer_sessions") or 0)
        rebuffer_rate = (rebuffer_sessions * 100.0 / raw_sessions) if raw_sessions > 0 else None
        if want_duration_dist and "_dur_rows" in raw_results:
            dur_rows = raw_results["_dur_rows"]
            dur_cnt = sum(int(r.get("all_dur_cnt") or 0) for r in dur_rows)
            avg_duration = (
                (sum(float(r.get("all_dur_sum") or 0.0) for r in dur_rows) / dur_cnt) if dur_cnt > 0 else None
            )
        else:
            pos_cnt = int(sess_overall.get("pos_dur_cnt") or 0)
            avg_duration = (float(sess_overall.get("pos_dur_sum") or 0.0) / pos_cnt) if pos_cnt > 0 else None
        br_s, br_c = ("br_sum_v", "br_cnt_v") if has_video_filter else ("br_sum_all", "br_cnt_all")
        bl_s, bl_c = ("bl_sum_v", "bl_cnt_v") if has_video_filter else ("bl_sum_all", "bl_cnt_all")
        if req_ts["throughput_ts"] and has["mtp"]:
            q_col = "_mtp_q" if has_video_filter else "_mtp_q_all"
            med_mtp = _q_item(sum_overall, q_col, 0)
        else:
            m_col = "_med_mtp_v" if has_video_filter else "_med_mtp_all"
            med_mtp = _scalar_float(sum_overall.get(m_col))
        result["overview"] = {
            "active_sessions": raw_sessions if sessions_known else None,
            "rebuffer_rate": round_fn(rebuffer_rate) if sessions_known and has_bs_effective else None,
            "avg_bitrate": round_fn(_safe_ratio(sum_overall.get(br_s), sum_overall.get(br_c))) if has["br"] else None,
            "avg_buffer_length": (
                round_fn(_safe_ratio(sum_overall.get(bl_s), sum_overall.get(bl_c))) if has["bl"] else None
            ),
            "median_throughput": round_fn(med_mtp) if has["mtp"] else None,
            "peak_viewers": int(raw_results.get("_peak_viewers") or 0) if sessions_known else None,
            "avg_session_duration": (
                int(round(float(avg_duration))) if sessions_known and avg_duration is not None else None
            ),
        }

    if "rebuffer_by_asn" in result:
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
