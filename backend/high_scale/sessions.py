"""High-scale session analytics and detail queries."""

from __future__ import annotations

import sys
import threading
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from backend.core import json_compat
from backend.core.clickhouse.client import has_non_publication_subquery
from backend.core.clickhouse.params import _date_value
from backend.high_scale._common import (
    REQUEST_TIMESTAMP_SQL as _REQUEST_TIMESTAMP,
)
from backend.high_scale._common import (
    format_iso_utc_or_empty as _iso,
)
from backend.high_scale._common import (
    is_real_clickhouse_client,
    parse_time_window,
    range_value,
    request_filter_clauses,
    visible_fact_clauses,
)
from backend.models.analytics import SessionDetailRequest, SessionsRequest
from backend.repositories.utils.response_cache import ResponseMemo, client_cache_token, service_digest_key
from backend.repositories.utils.response_shaping import (
    SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG,
    SESSIONS_DEFAULT_MIN_REQS_FLAG,
    SESSIONS_SORTABLE_COLUMNS,
    build_asn_label_map,
    normalize_sessions_sort,
    shape_sessions_envelope,
)
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_sessions_memo = ResponseMemo(ttl=30.0, maxsize=128)
_CacheRegistry.register("high_scale.sessions._response_cache", _sessions_memo.cache)
_sessions_ch_sem = threading.Semaphore(2)
_DEFAULT_MIN_REQS_FLAG = SESSIONS_DEFAULT_MIN_REQS_FLAG
_DEFAULT_MIN_4XX_PCT_FLAG = SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG
_SORTABLE = SESSIONS_SORTABLE_COLUMNS
_HELPER_COLUMNS = (
    "sid",
    "total_sessions",
    "any_rtt",
    "any_ja4",
    "any_edge",
    "any_edge_sid",
    "any_cmcd",
    "streaming_reqs",
    "has_rtt_row",
    "has_edge_sid_row",
    "observed_4xx",
    "observed_5xx",
    "status_missing",
)
_DETAIL_LIMIT = 500
_FULL_CTE_SORTS = frozenset({"unique_urls", "median_rtt_ms"})
_INDEX_FAST_SORTS = frozenset({"req_count", "session_start", "session_end", "ip", "ja4"})
# A half-open 30-minute bucket cannot contain a session break (>1800 whole seconds).
# Its first and last event suffice for the gaps to both neighboring buckets.
_SESSIONS_INDEX_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms,
            toUInt8(toFloat64OrNull(custom_fields['tcp_rtt']) IS NOT NULL) AS has_rtt,
            toUInt8(lower(custom_fields['edge']) IN ('1', 'true') OR lower(custom_fields['edge']) IN ('0', 'false')) AS has_edge,
            toUInt8(custom_fields['edge_sid'] != '') AS has_esid,
            toUInt8(cmcd['sid'] != '') AS has_cmcd
        FROM request_facts
        {where_clause}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            toUInt64(count()) AS b_reqs,
            toUInt8(max(has_rtt)) AS b_rtt,
            toUInt8(max(has_edge)) AS b_edge,
            toUInt8(max(has_esid)) AS b_esid,
            toUInt8(max(has_cmcd)) AS b_cmcd
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            max(b_rtt) AS p_rtt,
            max(b_edge) AS p_edge,
            max(b_esid) AS p_esid,
            max(b_cmcd) AS p_cmcd,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs)), CAST([], 'Array(Tuple(UInt64, UInt64, UInt64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ), 'UTC') AS session_end,
            if(
                sess_idx = 0,
                toUInt64(p_reqs),
                toUInt64(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                )))
            ) AS req_count,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
            toUInt64(0) AS total_bytes,
            toUInt64(p_edge) AS edge_count,
            toUInt64(0) AS shield_count,
            p_rtt AS has_rtt_row,
            p_esid AS has_edge_sid_row,
            toUInt64(p_cmcd) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
                toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_SLIM_INDEX_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms
        FROM request_facts
        PREWHERE {where}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            toUInt64(count()) AS b_reqs
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs)), CAST([], 'Array(Tuple(UInt64, UInt64, UInt64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ), 'UTC') AS session_end,
            if(
                sess_idx = 0,
                toUInt64(p_reqs),
                toUInt64(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                )))
            ) AS req_count,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
            toUInt64(0) AS total_bytes,
            toUInt64(0) AS edge_count,
            toUInt64(0) AS shield_count,
            toUInt8(0) AS has_rtt_row,
            toUInt8(0) AS has_edge_sid_row,
            toUInt64(0) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
                toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms,
            toUInt64(greatest(toInt64OrZero(custom_fields['resp_bytes']), 0)) AS resp_bytes,
            toUInt64(ifNull(toInt32OrNull(custom_fields['status']) > 0, 0) = 0) AS status_missing_flag,
            toUInt64(toInt32OrZero(custom_fields['status']) >= 400 AND toInt32OrZero(custom_fields['status']) < 500) AS is_4xx,
            toUInt64(toInt32OrZero(custom_fields['status']) >= 500) AS is_5xx,
            toUInt64(lower(custom_fields['edge']) IN ('1', 'true')) AS is_edge,
            toUInt64(lower(custom_fields['edge']) IN ('0', 'false')) AS is_shield,
            toUInt8(toFloat64OrNull(custom_fields['tcp_rtt']) IS NOT NULL) AS has_rtt,
            toUInt8(custom_fields['edge_sid'] != '') AS has_esid,
            toUInt64(cmcd['sid'] != '') AS is_cmcd
        FROM request_facts
        {where_clause}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            toUInt64(count()) AS b_reqs,
            toUInt64(sum(is_4xx)) AS b_4xx,
            toUInt64(sum(is_5xx)) AS b_5xx,
            toUInt64(sum(status_missing_flag)) AS b_missing,
            toUInt64(sum(resp_bytes)) AS b_bytes,
            toUInt64(sum(is_edge)) AS b_edge,
            toUInt64(sum(is_shield)) AS b_shield,
            toUInt8(max(has_rtt)) AS b_rtt,
            toUInt8(max(has_esid)) AS b_esid,
            toUInt64(sum(is_cmcd)) AS b_stream
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            sum(b_4xx) AS p_4xx,
            sum(b_5xx) AS p_5xx,
            sum(b_missing) AS p_missing,
            sum(b_bytes) AS p_bytes,
            sum(b_edge) AS p_edge,
            sum(b_shield) AS p_shield,
            max(b_rtt) AS p_rtt,
            max(b_esid) AS p_esid,
            sum(b_stream) AS p_stream,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs, b_4xx, b_5xx, b_missing, b_bytes, b_edge, b_shield, b_rtt, b_esid, b_stream)), CAST([], 'Array(Tuple(UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt8, UInt8, UInt64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_sliced AS (
        SELECT
            ip,
            ja4,
            p_min_ms,
            p_max_ms,
            p_reqs,
            p_4xx,
            p_5xx,
            p_missing,
            p_bytes,
            p_edge,
            p_shield,
            p_rtt,
            p_esid,
            p_stream,
            sess_idx,
            if(
                sess_idx = 0,
                CAST([], 'Array(Tuple(UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt64, UInt8, UInt8, UInt64))'),
                arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                )
            ) AS s_b
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(s_b[1].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_max_ms), toInt64(s_b[-1].2)), 'UTC') AS session_end,
            if(sess_idx = 0, toUInt64(p_reqs), toUInt64(arraySum(x -> x.3, s_b))) AS req_count,
            if(sess_idx = 0, toUInt64(p_4xx), toUInt64(arraySum(x -> x.4, s_b))) AS observed_4xx,
            if(sess_idx = 0, toUInt64(p_5xx), toUInt64(arraySum(x -> x.5, s_b))) AS observed_5xx,
            if(sess_idx = 0, toUInt64(p_missing), toUInt64(arraySum(x -> x.6, s_b))) AS status_missing,
            if(sess_idx = 0, toUInt64(p_bytes), toUInt64(arraySum(x -> x.7, s_b))) AS total_bytes,
            if(sess_idx = 0, toUInt64(p_edge), toUInt64(arraySum(x -> x.8, s_b))) AS edge_count,
            if(sess_idx = 0, toUInt64(p_shield), toUInt64(arraySum(x -> x.9, s_b))) AS shield_count,
            if(sess_idx = 0, toUInt8(p_rtt), toUInt8(arrayMax(x -> x.10, s_b))) AS has_rtt_row,
            if(sess_idx = 0, toUInt8(p_esid), toUInt8(arrayMax(x -> x.11, s_b))) AS has_edge_sid_row,
            if(sess_idx = 0, toUInt64(p_stream), toUInt64(arraySum(x -> x.12, s_b))) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM sessions_sliced
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(status_missing = 0, observed_4xx, NULL) AS reqs_4xx,
            if(status_missing = 0, observed_5xx, NULL) AS reqs_5xx,
            multiIf(req_count >= {{min_reqs_flag:UInt32}}
                OR (req_count > 0 AND (observed_4xx * 100.0 / req_count) >= {{min_4xx_pct_flag:Float64}}),
                toUInt8(1), status_missing > 0, CAST(NULL, 'Nullable(UInt8)'), toUInt8(0)) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            {request_timestamp} AS ts,
            country,
            toInt32OrNull(custom_fields['asn']) AS asn,
            url,
            custom_fields['edge'] AS edge,
            custom_fields['edge_sid'] AS edge_sid,
            custom_fields['ua'] AS ua,
            if(toInt32OrNull(custom_fields['status']) > 0, toInt32OrNull(custom_fields['status']), NULL) AS status,
            toInt64OrZero(custom_fields['resp_bytes']) AS resp_bytes,
            toFloat64OrNull(custom_fields['tcp_rtt']) AS tcp_rtt,
            cmcd['sid'] AS cmcd_sid
        FROM request_facts
        {where_clause}
    ),
    base AS (
        SELECT
            ip,
            ja4,
            toStartOfMinute(ts) AS bucket_ts,
            min(ts) AS min_ts,
            max(ts) AS max_ts,
            count() AS req_count,
            min(asn) AS asn,
            min(country) AS country,
            uniqState(url) AS url_state,
            min(ua) AS ua,
            sum(if(status >= 400 AND status < 500, 1, 0)) AS observed_4xx,
            sum(if(status >= 500, 1, 0)) AS observed_5xx,
            countIf(status IS NULL) AS status_missing,
            sum(resp_bytes) AS total_bytes,
            medianState(tcp_rtt) AS rtt_state,
            sum(if(lower(edge) IN ('1', 'true'), 1, 0)) AS edge_count,
            sum(if(lower(edge) IN ('0', 'false'), 1, 0)) AS shield_count,
            max(edge_sid) AS edge_sid,
            sum(if(cmcd_sid != '', 1, 0)) AS streaming_reqs
        FROM raw_events
        GROUP BY ip, ja4, bucket_ts
    ),
    gaps AS (
        SELECT
            *,
            dateDiff('second', lagInFrame(max_ts) OVER (PARTITION BY ip, ja4 ORDER BY min_ts), min_ts) AS gap
        FROM base
    ),
    sessions_raw AS (
        SELECT
            *,
            sum(if(gap IS NULL OR gap > 1800, 1, 0)) OVER (
                PARTITION BY ip, ja4 ORDER BY min_ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS sid
        FROM gaps
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            min(min_ts) AS session_start,
            max(max_ts) AS session_end,
            sum(req_count) AS req_count,
            min(asn) AS asn,
            min(country) AS country,
            uniqMerge(url_state) AS unique_urls,
            min(ua) AS ua,
            sum(observed_4xx) AS observed_4xx,
            sum(observed_5xx) AS observed_5xx,
            sum(status_missing) AS status_missing,
            sum(total_bytes) AS total_bytes,
            medianMerge(rtt_state) / 1000.0 AS median_rtt_ms,
            sum(edge_count) AS edge_count,
            sum(shield_count) AS shield_count,
            max(edge_sid) AS edge_sid,
            sum(streaming_reqs) AS streaming_reqs,
            sid
        FROM sessions_raw
        GROUP BY ip, ja4, sid
    ),
    flagged_sessions AS (
        SELECT
            *,
            toUInt8(median_rtt_ms IS NOT NULL) AS has_rtt_row,
            toUInt8(edge_sid != '') AS has_edge_sid_row,
            if(status_missing = 0, observed_4xx, NULL) AS reqs_4xx,
            if(status_missing = 0, observed_5xx, NULL) AS reqs_5xx,
            multiIf(req_count >= {{min_reqs_flag:UInt32}}
                OR (req_count > 0 AND (observed_4xx * 100.0 / req_count) >= {{min_4xx_pct_flag:Float64}}),
                toUInt8(1), status_missing > 0, CAST(NULL, 'Nullable(UInt8)'), toUInt8(0)) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_FILTERED = """
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
"""
_asn_label_map = build_asn_label_map


def _as_dt(val: Any) -> datetime | None:
    if isinstance(val, datetime):
        return val
    if isinstance(val, str):
        return range_value(val) if val else None
    return None


def _enrich_paginated_sessions(
    service: HighScaleService,
    rows: list[dict[str, Any]],
    where: str,
    params: dict[str, Any],
    *,
    request_timestamp: str = _REQUEST_TIMESTAMP,
) -> None:
    pk_idxs: list[int] = []
    pk_ips: list[str] = []
    pk_ja4s: list[str] = []
    pk_starts: list[str] = []
    pk_ends: list[str] = []
    enrich_params: dict[str, Any] = dict(params)
    min_start: datetime | None = None
    max_end: datetime | None = None
    unique_ips: list[str] = []
    seen_ips: set[str] = set()
    for idx, row in enumerate(rows):
        row.setdefault("asn", None)
        row.setdefault("country", "")
        row.setdefault("unique_urls", 0)
        row.setdefault("ua", "")
        row.setdefault("median_rtt_ms", None)
        row.setdefault("edge_sid", "")
        s_dt, e_dt = _as_dt(row.get("session_start")), _as_dt(row.get("session_end"))
        if s_dt is None or e_dt is None:
            continue
        if min_start is None or s_dt < min_start:
            min_start = s_dt
        if max_end is None or e_dt > max_end:
            max_end = e_dt
        ip_val = str(row.get("ip") or "")
        ja4_val = str(row.get("ja4") or "")
        if ip_val not in seen_ips:
            seen_ips.add(ip_val)
            unique_ips.append(ip_val)
        pk_idxs.append(idx)
        pk_ips.append(ip_val)
        pk_ja4s.append(ja4_val)
        pk_starts.append(_date_value(s_dt))
        pk_ends.append(_date_value(e_dt))
    if not pk_idxs or not unique_ips:
        return
    if min_start is not None:
        enrich_params["start_time"] = min_start
        enrich_params["scan_start"] = min_start.replace(microsecond=0)
    if max_end is not None:
        enrich_params["end_time"] = max_end + timedelta(milliseconds=1)
    enrich_params["en_idxs"] = json_compat.dumps(pk_idxs).decode("utf-8")
    enrich_params["en_ips"] = json_compat.dumps(pk_ips).decode("utf-8")
    enrich_params["en_ja4s"] = json_compat.dumps(pk_ja4s).decode("utf-8")
    enrich_params["en_starts"] = json_compat.dumps(pk_starts).decode("utf-8")
    enrich_params["en_ends"] = json_compat.dumps(pk_ends).decode("utf-8")
    enrich_params["en_uips"] = json_compat.dumps(unique_ips).decode("utf-8")
    is_real_ch = is_real_clickhouse_client(service.client)
    use_prewhere = is_real_ch and not has_non_publication_subquery(where)
    uip_in = "client_ip IN JSONExtract({en_uips:String}, 'Array(String)')"
    enrich_filter_sql = (
        f"PREWHERE {where} AND {uip_in} WHERE {request_timestamp} >= pk.pk_start AND {request_timestamp} <= pk.pk_end "
        if use_prewhere
        else f"WHERE {where} AND {uip_in} AND {request_timestamp} >= pk.pk_start AND {request_timestamp} <= pk.pk_end "
    )
    enrich_sql = (
        "/* sessions:enrich */ "
        "WITH page_keys AS ("
        "    SELECT"
        "        t.1 AS pk_idx,"
        "        t.2 AS pk_ip,"
        "        t.3 AS pk_ja4,"
        "        toDateTime64(t.4, 3, 'UTC') AS pk_start,"
        "        toDateTime64(t.5, 3, 'UTC') AS pk_end "
        "    FROM ("
        "        SELECT arrayJoin(arrayZip("
        "            JSONExtract({en_idxs:String}, 'Array(UInt32)'),"
        "            JSONExtract({en_ips:String}, 'Array(String)'),"
        "            JSONExtract({en_ja4s:String}, 'Array(String)'),"
        "            JSONExtract({en_starts:String}, 'Array(String)'),"
        "            JSONExtract({en_ends:String}, 'Array(String)')"
        "        )) AS t"
        "    )"
        ") "
        "SELECT "
        "    pk.pk_idx AS row_idx, "
        "    count() AS en_req_count, "
        f"    min({request_timestamp}) AS en_session_start, "
        f"    max({request_timestamp}) AS en_session_end, "
        "    min(toInt32OrNull(custom_fields['asn'])) AS en_asn, "
        "    min(country) AS en_country, "
        "    uniq(url) AS en_unique_urls, "
        "    min(custom_fields['ua']) AS en_ua, "
        "    median(toFloat64OrNull(custom_fields['tcp_rtt'])) / 1000.0 AS en_median_rtt_ms, "
        "    max(custom_fields['edge_sid']) AS en_edge_sid, "
        "    sum(if(toInt32OrZero(custom_fields['status']) >= 400 AND toInt32OrZero(custom_fields['status']) < 500, 1, 0)) AS en_reqs_4xx, "
        "    sum(if(toInt32OrZero(custom_fields['status']) >= 500, 1, 0)) AS en_reqs_5xx, "
        "    countIf(toInt32OrNull(custom_fields['status']) > 0) AS en_status_known, "
        "    sum(greatest(toInt64OrZero(custom_fields['resp_bytes']), 0)) AS en_total_bytes, "
        "    sum(if(lower(custom_fields['edge']) IN ('1', 'true'), 1, 0)) AS en_edge_count, "
        "    sum(if(lower(custom_fields['edge']) IN ('0', 'false'), 1, 0)) AS en_shield_count, "
        "    sum(if(cmcd['sid'] != '', 1, 0)) AS en_streaming_reqs "
        "FROM request_facts "
        "INNER JOIN page_keys AS pk "
        "    ON client_ip = pk.pk_ip AND custom_fields['ja4'] = pk.pk_ja4 "
        f"{enrich_filter_sql}"
        "GROUP BY pk.pk_idx"
    )
    enriched_rows = service.client.execute(enrich_sql, enrich_params)
    for en_row in enriched_rows:
        idx = int(en_row["row_idx"])
        if 0 <= idx < len(rows):
            rows[idx]["asn"] = en_row.get("en_asn", en_row.get("asn"))
            rows[idx]["country"] = en_row.get("en_country", en_row.get("country")) or ""
            rows[idx]["unique_urls"] = int(en_row.get("en_unique_urls", en_row.get("unique_urls")) or 0)
            rows[idx]["ua"] = en_row.get("en_ua", en_row.get("ua")) or ""
            rows[idx]["median_rtt_ms"] = en_row.get("en_median_rtt_ms", en_row.get("median_rtt_ms"))
            rows[idx]["edge_sid"] = en_row.get("en_edge_sid", en_row.get("edge_sid")) or ""
            if "en_reqs_4xx" in en_row:
                r_cnt = int(rows[idx].get("req_count") or 0)
                r_4xx = int(en_row.get("en_reqs_4xx") or 0)
                r_stream = int(en_row.get("en_streaming_reqs") or 0)
                min_reqs = int(params.get("min_reqs_flag", _DEFAULT_MIN_REQS_FLAG))
                min_4xx_pct = float(params.get("min_4xx_pct_flag", _DEFAULT_MIN_4XX_PCT_FLAG))
                status_known = int(en_row.get("en_status_known") or 0)
                complete = status_known == r_cnt
                rows[idx]["reqs_4xx"] = r_4xx if complete else None
                rows[idx]["reqs_5xx"] = int(en_row.get("en_reqs_5xx") or 0) if complete else None
                rows[idx]["total_bytes"] = int(en_row.get("en_total_bytes") or 0)
                rows[idx]["edge_count"] = int(en_row.get("en_edge_count") or 0)
                rows[idx]["shield_count"] = int(en_row.get("en_shield_count") or 0)
                rows[idx]["streaming_reqs"] = r_stream
                proven = (r_cnt >= min_reqs) or (r_cnt > 0 and (r_4xx * 100.0 / r_cnt) >= min_4xx_pct)
                rows[idx]["flagged"] = True if proven else False if complete else None
                rows[idx]["is_streaming"] = bool(r_stream > 0)


def sessions_endpoint(
    service: HighScaleService, req: SessionsRequest, start_time: str | None, end_time: str | None
) -> dict[str, Any]:
    start_dt, end_dt = parse_time_window(start_time, end_time, timedelta(days=7))
    min_reqs_flag = req.min_reqs_flag if req.min_reqs_flag is not None else _DEFAULT_MIN_REQS_FLAG
    min_4xx_pct_flag = req.min_4xx_pct_flag if req.min_4xx_pct_flag is not None else _DEFAULT_MIN_4XX_PCT_FLAG
    filter_clauses, filter_params = request_filter_clauses(req.filters, service_id=service.service_id)
    precise_bounds = []
    if start_dt.microsecond:
        precise_bounds.append(f"{_REQUEST_TIMESTAMP} >= {{start_time:DateTime64(3)}}")
    if end_dt.microsecond:
        precise_bounds.append(f"{_REQUEST_TIMESTAMP} < {{end_time:DateTime64(3)}}")
    where = " AND ".join(
        [
            *visible_fact_clauses("request", client=service.client, service_id=service.service_id),
            "event_timestamp >= {scan_start:DateTime64(3)}",
            "event_timestamp < {end_time:DateTime64(3)}",
            *precise_bounds,
            *filter_clauses,
        ]
    )
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start_time": start_dt,
        "scan_start": start_dt.replace(microsecond=0),
        "end_time": end_dt,
        "min_reqs_flag": min_reqs_flag,
        "min_4xx_pct_flag": min_4xx_pct_flag,
        "flagged_only": 1 if req.flagged_only else 0,
        "streaming_only": 1 if req.streaming_only else 0,
        **filter_params,
    }
    is_real_ch = is_real_clickhouse_client(service.client)
    sort_by, sort_dir = normalize_sessions_sort(req.sort_by, str(req.sort_dir))
    use_index_fast = not req.flagged_only and not req.streaming_only and sort_by in _INDEX_FAST_SORTS
    eff_where = (
        service.client.rewrite_publication_fence(where, params)
        if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
        else where
    )
    request_timestamp_expr = "event_timestamp" if (is_real_ch and not precise_bounds) else _REQUEST_TIMESTAMP
    use_slim_index = is_real_ch and use_index_fast and not has_non_publication_subquery(eff_where)
    use_fast_prewhere = is_real_ch and not has_non_publication_subquery(eff_where)
    if use_slim_index:
        fast_cte = _SESSIONS_SLIM_INDEX_FAST_CTE.format(where=eff_where, request_timestamp=request_timestamp_expr)
    elif use_index_fast:
        fast_cte = _SESSIONS_INDEX_FAST_CTE.format(
            where_clause=f"WHERE {where}", request_timestamp=request_timestamp_expr
        )
    else:
        fast_cte = _SESSIONS_FAST_CTE.format(
            where_clause=f"PREWHERE {eff_where}" if use_fast_prewhere else f"WHERE {where}",
            request_timestamp=request_timestamp_expr,
        )
    cte = (
        _SESSIONS_CTE.format(
            where_clause=f"PREWHERE {eff_where}" if use_fast_prewhere else f"WHERE {where}",
            request_timestamp=request_timestamp_expr,
        )
        if sort_by in _FULL_CTE_SORTS
        else fast_cte
    )
    memo_key = service_digest_key(
        service.service_id,
        {
            "cid": client_cache_token(service.client),
            "s": start_dt.isoformat() if start_time else start_dt.strftime("%Y-%m-%dT%H:%M"),
            "e": end_dt.isoformat() if end_time else end_dt.strftime("%Y-%m-%dT%H:%M"),
            "p": req.page,
            "l": req.limit,
            "sb": sort_by,
            "sd": sort_dir,
            "mr": min_reqs_flag,
            "m4": min_4xx_pct_flag,
            "fo": bool(req.flagged_only),
            "so": bool(req.streaming_only),
            "fc": list(filter_clauses),
            "fp": sorted((k, str(v)) for k, v in filter_params.items()),
        },
    )
    cached = _sessions_memo.get_with_telemetry(memo_key)
    if cached is not None:
        return {**cached, "sessions": [dict(r) for r in cached.get("sessions", [])]}

    from backend import config as svcconfig

    try:
        svc_cfg = svcconfig.load_config(service.service_id)
    except Exception:
        svc_cfg = None

    def _compute() -> dict[str, Any]:
        if (cached_inner := _sessions_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        if svc_cfg is not None:
            outer_select = (
                """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                if use_slim_index and cte is fast_cte
                else """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
    """
            )
        else:
            outer_select = (
                """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                if use_slim_index and cte is fast_cte
                else """
    SELECT *,
           count() OVER () AS total_sessions,
           max(has_rtt_row) OVER () AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           max(edge_count + shield_count > 0) OVER () AS any_edge,
           max(has_edge_sid_row) OVER () AS any_edge_sid,
           max(streaming_reqs > 0) OVER () AS any_cmcd
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
    """
            )
        page_sql = (
            "/* sessions:page */ "
            + cte
            + outer_select
            + f"ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
            "LIMIT {limit:UInt32} OFFSET {offset:UInt32}"
        )
        page_params = {**params, "limit": req.limit, "offset": (req.page - 1) * req.limit}
        if is_real_ch:
            with _sessions_ch_sem:
                if (cached_sem := _sessions_memo.get_with_telemetry(memo_key)) is not None:
                    return cached_sem
                raw_page_rows = service.client.execute(page_sql, page_params)
        else:
            raw_page_rows = service.client.execute(page_sql, page_params)
        rows = [dict(r) for r in raw_page_rows]
        if rows and "unique_urls" not in rows[0]:
            _enrich_paginated_sessions(
                service,
                rows,
                eff_where if (use_slim_index or (not use_index_fast and use_fast_prewhere)) else where,
                params,
                request_timestamp=request_timestamp_expr,
            )
        if rows:
            total = int(rows[0]["total_sessions"])
        elif req.page > 1:
            counted = service.client.execute(
                "/* sessions:count */ " + fast_cte + "SELECT count() AS total_sessions" + _FILTERED, params
            )
            total = int(counted[0]["total_sessions"]) if counted else 0
        else:
            total = 0
        first = rows[0] if rows else {}
        sessions: list[dict[str, Any]] = []
        for row in rows:
            session = {key: value for key, value in row.items() if key not in _HELPER_COLUMNS}
            session["session_start"] = _iso(session.get("session_start"))
            session["session_end"] = _iso(session.get("session_end"))
            session["flagged"] = None if session.get("flagged") is None else bool(session["flagged"])
            session["is_streaming"] = bool(session.get("is_streaming"))
            sessions.append(session)
        if svc_cfg is not None:
            active_fields = set(svcconfig.active_log_field_ids(svc_cfg))
            has_rtt = ("tcp_rtt" in active_fields) or ("client_rtt_us" in active_fields)
            has_ja4 = "ja4" in active_fields
            has_edge = "edge" in active_fields
            has_edge_sid = "edge_sid" in active_fields
            has_cmcd = svcconfig.is_cmcd_enabled(svc_cfg) or ("cmcd_sid" in active_fields)
        else:
            has_rtt = bool(first.get("any_rtt")) or (
                use_slim_index and any(r.get("median_rtt_ms") is not None for r in rows)
            )
            has_ja4 = bool(first.get("any_ja4"))
            has_edge = bool(first.get("any_edge")) or (
                use_slim_index
                and any((int(r.get("edge_count") or 0) + int(r.get("shield_count") or 0)) > 0 for r in rows)
            )
            has_edge_sid = bool(first.get("any_edge_sid")) or (
                use_slim_index and any(bool(r.get("edge_sid")) for r in rows)
            )
            has_cmcd = bool(first.get("any_cmcd")) or (
                use_slim_index and any(int(r.get("streaming_reqs") or 0) > 0 for r in rows)
            )
            if use_slim_index and rows and not has_cmcd:
                cmcd_probe = service.client.execute(
                    "SELECT 1 AS c FROM cmcd_projection_facts WHERE service_id = {service_id:String} "
                    "AND event_timestamp >= {start_time:DateTime64(3)} "
                    "AND event_timestamp < {end_time:DateTime64(3)} AND cmcd['sid'] != '' LIMIT 1",
                    params,
                )
                has_cmcd = bool(cmcd_probe)
        result = shape_sessions_envelope(
            sessions,
            total=total,
            page=req.page,
            limit=req.limit,
            has_rtt=has_rtt,
            has_ja4=has_ja4,
            has_edge=has_edge,
            has_edge_sid=has_edge_sid,
            has_cmcd=has_cmcd,
            min_reqs_flag=min_reqs_flag,
            min_4xx_pct_flag=min_4xx_pct_flag,
            service_id=service.service_id,
            asn_label_resolver=_asn_label_map,
        )
        _sessions_memo.put(memo_key, result)
        return result

    out = _sessions_memo.coalesce(f"hs_sessions:{memo_key}", _compute)
    return {**out, "sessions": [dict(r) for r in out.get("sessions", [])]}


def sessions_detail(
    service: HighScaleService,
    req: SessionDetailRequest,
    start_time: str | None,
    end_time: str | None,
    ip: str,
    ja4: str | None,
) -> dict[str, Any]:
    start_dt, end_dt = parse_time_window(start_time, end_time, timedelta(days=7))
    ja4_filter = (ja4 or "") if req.session_token or ja4 else None
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if is_real_ch and start_time is not None and end_time is not None:
        memo_key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_sessions_detail",
                "cid": client_cache_token(service.client),
                "s": start_dt.isoformat(),
                "e": end_dt.isoformat(),
                "ip": ip,
                "ja4": ja4_filter,
            },
        )
        if (cached := _sessions_memo.get_with_telemetry(memo_key)) is not None:
            return cached
    clauses = [
        *visible_fact_clauses("request"),
        "client_ip = {ip:String}",
        "event_timestamp >= {scan_start:DateTime64(3)}",
        "event_timestamp <= {end_time:DateTime64(3)}",
        "precise_timestamp >= {start_time:DateTime64(3)}",
        "precise_timestamp <= {end_time:DateTime64(3)}",
    ]
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start_time": start_dt,
        "scan_start": start_dt.replace(microsecond=0),
        "end_time": end_dt,
        "ip": ip,
    }
    if ja4_filter is not None:
        clauses.append("custom_fields['ja4'] = {ja4:String}")
        params["ja4"] = ja4_filter
    data = service.client.execute(
        f"""
    /* sessions:detail */
    WITH {_REQUEST_TIMESTAMP} AS precise_timestamp
    SELECT
        client_ip AS ip,
        custom_fields['ja4'] AS ja4,
        precise_timestamp AS timestamp,
        country,
        custom_fields['host'] AS host,
        url,
        toInt32OrZero(custom_fields['status']) AS status,
        custom_fields['method'] AS method,
        custom_fields['proto'] AS protocol,
        toInt64OrZero(custom_fields['resp_bytes']) AS resp_bytes,
        toFloat64OrNull(custom_fields['elapsed']) AS elapsed,
        toFloat64OrZero(custom_fields['tcp_rtt']) AS tcp_rtt,
        custom_fields['cache'] AS cache,
        custom_fields['pop'] AS pop,
        custom_fields['edge'] AS edge,
        custom_fields['edge_sid'] AS edge_sid,
        custom_fields['ua'] AS ua,
        toInt32OrNull(custom_fields['asn']) AS asn,
        nullIf(cmcd['ot'], '') AS cmcd_ot,
        toInt64OrNull(cmcd['br']) AS cmcd_br,
        toInt64OrNull(cmcd['bl']) AS cmcd_bl,
        nullIf(cmcd['sf'], '') AS cmcd_sf,
        nullIf(cmcd['st'], '') AS cmcd_st,
        toInt64OrNull(cmcd['d']) AS cmcd_d,
        toInt64OrNull(cmcd['mtp']) AS cmcd_mtp,
        toInt64OrNull(cmcd['tb']) AS cmcd_tb,
        if(cmcd['bs'] = '', NULL, lower(cmcd['bs']) IN ('true', '1')) AS cmcd_bs,
        if(cmcd['su'] = '', NULL, lower(cmcd['su']) IN ('true', '1')) AS cmcd_su,
        nullIf(cmcd['cid'], '') AS cmcd_cid,
        nullIf(cmcd['sid'], '') AS cmcd_sid,
        toInt32OrNull(cmcd['v']) AS cmcd_v
    FROM request_facts
    WHERE """
        + " AND ".join(clauses)
        + f" ORDER BY timestamp ASC LIMIT {_DETAIL_LIMIT}",
        params,
    )
    for row in data:
        if row.get("timestamp"):
            row["timestamp"] = _iso(row["timestamp"])
    out = {"data": data, "columns": list(data[0].keys()) if data else []}
    if memo_key is not None:
        _sessions_memo.put(memo_key, dict(out))
        return _sessions_memo.result(out, state="miss")
    return out


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "sessions", sys.modules[__name__])
