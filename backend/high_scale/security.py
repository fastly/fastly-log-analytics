"""High-scale security, bot verification, NGWAF, proxy & threat-intel analytics, and minute projections."""

from __future__ import annotations

import contextvars
import json
import os
import sys
from collections import defaultdict
from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from backend.core.clickhouse.constants import (
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.request_telemetry import HighScaleSections, clickhouse_source
from backend.high_scale._common import (
    _VCL_ENUM_DECODE_MAP,
    _VIRTUAL_CSV_COLUMNS,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    _bucket_case,
    is_real_clickhouse_client,
    normalize_cache_bound,
    parse_time_window,
    pk_range_or_expr,
    visible_publication_fence_sql,
)
from backend.high_scale._common import (
    bucket as _bucket,
)
from backend.high_scale._common import build_clickhouse_filters as _build_clickhouse_filters
from backend.high_scale._common import (
    text as _text,
)
from backend.high_scale.breakdowns import (
    DimensionBreakdownSpec,
    _breakdown_sql_col,
    build_coalesced_breakdown_branch,
    build_standalone_breakdown_sql,
    shape_coalesced_breakdown_rows,
    shape_standalone_breakdown_rows,
)
from backend.high_scale.capture import PROXY_TYPE_OBSERVED, WAF_RULE_FIELDS, covers
from backend.models.analytics import SecurityAggregatesResponse, SecurityTopBotsResponse
from backend.repositories.security import _BOT_UA_CLASSIFY_LIMIT, classify_ua_counts, summarize_wellknown_bot_rows
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    cache_result,
    client_cache_token,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.repositories.utils.response_shaping import (
    SECURITY_CONN_REUSE_BUCKETS,
    SECURITY_CONN_REUSE_LAST,
    SECURITY_REQ_HEADER_BUCKETS,
    SECURITY_REQ_HEADER_LAST,
    clamp_bucket_seconds,
    finish_security_proxies,
    shape_security_bucket_rows,
    shape_security_cipher_row,
    shape_security_fingerprint_row,
    shape_security_ngwaf_bot_row,
    shape_security_ngwaf_top_bot_row,
    shape_security_threat_intel_row,
    shape_security_top_ip_header_row,
)
from backend.repositories.utils.response_shaping import (
    opt_float as _flt,
)
from backend.utils.bounded_cache import CacheRegistry
from backend.utils.date_utils import safe_iso

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_security_memo = ResponseMemo(ttl=60.0, maxsize=128, prewarmer=False, invalidate_on_ingest=False)
CacheRegistry.register("hs_security_aggregates_memo", _security_memo.cache)

_WHERE = "__WHERE__"

_REQ_HEADER_BUCKETS = SECURITY_REQ_HEADER_BUCKETS
_REQ_HEADER_LAST = SECURITY_REQ_HEADER_LAST
_CONN_REUSE_BUCKETS = SECURITY_CONN_REUSE_BUCKETS
_CONN_REUSE_LAST = SECURITY_CONN_REUSE_LAST

from backend.utils.pop_utils import _effective_pop_lat_lon_map

_POP_COORDS = tuple((code, lat, lon) for code, (lat, lon) in sorted(_effective_pop_lat_lon_map().items()))
_POP_DEFAULT = (38.0, -97.0)
_IS_IPV6 = "lower(custom_fields['is_ipv6']) IN ('1', 'true', 't', 'yes')"
_IPV6_OBSERVED = "lower(custom_fields['is_ipv6']) IN ('1', 'true', 't', 'yes', '0', 'false', 'f', 'no')"
_IS_IPV6_VALUE = "lower(value) IN ('1', 'true', 't', 'yes')"
_IPV6_OBSERVED_VALUE = "lower(value) IN ('1', 'true', 't', 'yes', '0', 'false', 'f', 'no')"
_VB_PREFIX_PRED = "startsWith(lower(value), 'verified-bot.') AND length(value) > length('VERIFIED-BOT.')"
_IS_BOT = "lower(custom_fields['is_bot']) IN ('1', 'true', 't', 'yes')"
_BOT_OBSERVED = "lower(custom_fields['is_bot']) IN ('1', 'true', 't', 'yes', '0', 'false', 'f', 'no')"


def _pop_coord(index: int, default: float) -> str:
    arms = ", ".join(f"pop = '{name}', {(lat, lon)[index]}" for name, lat, lon in _POP_COORDS)
    return f"multiIf({arms}, {default})"


def _pop_coord_transform(index: int, default: float) -> str:
    keys = ", ".join(f"'{name}'" for name, _, _ in _POP_COORDS)
    vals = ", ".join(f"{(lat, lon)[index]}" for _, lat, lon in _POP_COORDS)
    return f"transform(custom_fields['pop'], [{keys}], [{vals}], {default})"


_POP_LAT = _pop_coord(0, _POP_DEFAULT[0])
_POP_LON = _pop_coord(1, _POP_DEFAULT[1])
_POP_LAT_FAST = _pop_coord_transform(0, _POP_DEFAULT[0])
_POP_LON_FAST = _pop_coord_transform(1, _POP_DEFAULT[1])
_DISTANCE_KM = (
    "6371 * 2 * asin(sqrt(pow(sin(radians(lat - pop_lat) / 2), 2) "
    "+ cos(radians(pop_lat)) * cos(radians(lat)) * pow(sin(radians(lon - pop_lon) / 2), 2)))"
)
_DISTANCE_KM_FAST = "greatCircleDistance(lon, lat, pop_lon, pop_lat) / 1000.0"
_IMPOSSIBLE_DISTANCE = (
    f"multiIf(rtt_min IS NULL OR rtt_min >= 200000 OR lat IS NULL OR lon IS NULL, 0, "
    f"ifNull({_DISTANCE_KM} > (rtt_min / 1000.0 * 100.0 + 150.0), 0))"
)
_TUNNEL = "ifNull(rtt_min > 0 AND tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.1, 0)"


_REQUEST_AGG_WEIGHT = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
_SEC_DIM_WEIGHT = "if(w_requests > 0, w_requests, toFloat64(requests))"
_SEC_DIM_VERIFIED_WEIGHT = "if(w_requests > 0, w_verified_count, toFloat64(verified_count))"
_SEC_DIM_IMPERSONATOR_WEIGHT = "if(w_requests > 0, w_impersonator_count, toFloat64(impersonator_count))"
_SEC_DIM_UNVERIFIED_WEIGHT = "if(w_requests > 0, w_unverified_count, toFloat64(unverified_count))"
_SAMPLE_PROB = "toFloat64OrNull(nullIf(custom_fields['sample_prob'], ''))"


def _request_weight_expr(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    prob = "`_cf_sample_prob`" if target == REQUEST_FACTS_V2_TABLE else _SAMPLE_PROB
    return f"ifNull(if(isNotNull({prob}) AND isFinite({prob}) AND {prob} > 0 AND {prob} <= 1, 1.0 / {prob}, 1.0), 1.0)"


def _weight_breakdown_sql(sql: str, table: str, *, coalesced: bool) -> str:
    w = _request_weight_expr(table)
    if coalesced:
        return (
            sql.replace("toUInt64(count()) AS v2", f"sum({w}) AS v2")
            .replace("toUInt64(sum(v2) OVER ()) AS v3", "toFloat64(sum(v2) OVER ()) AS v3")
            .replace("toUInt64(0) AS v3", "toFloat64(0) AS v3")
        )
    return sql.replace("count() AS request_count", f"sum({w}) AS request_count")


def _is_v2_table(table: str | None) -> bool:
    return (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE


def _format_v2_client_ip_sql(col: str) -> str:
    return REQUEST_FACTS_V2_CLIENT_IP_SQL.replace("(client_ip)", f"({col})")


def _is_ipv6_expr(table: str | None = None) -> str:
    return "`_cf_is_ipv6` = 1" if _is_v2_table(table) else _IS_IPV6


def _ipv6_observed_expr(table: str | None = None) -> str:
    return "isNotNull(`_cf_is_ipv6`)" if _is_v2_table(table) else _IPV6_OBSERVED


def _is_bot_expr(table: str | None = None) -> str:
    return "`_cf_is_bot` = 1" if _is_v2_table(table) else _IS_BOT


def _bot_observed_expr(table: str | None = None) -> str:
    return "isNotNull(`_cf_is_bot`)" if _is_v2_table(table) else _BOT_OBSERVED


def _req_header_bytes_expr(table: str | None = None) -> str:
    return (
        "toUInt64(`_cf_req_header_bytes`)"
        if _is_v2_table(table)
        else "toUInt64OrNull(custom_fields['req_header_bytes'])"
    )


def _conn_requests_expr(table: str | None = None) -> str:
    return "toUInt64(`_cf_conn_requests`)" if _is_v2_table(table) else "toUInt64OrNull(custom_fields['conn_requests'])"


def _proxy_source(table: str | None = None) -> str:
    if not _is_v2_table(table):
        return _PROXY_SOURCE
    return (
        f"FROM (SELECT {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip, custom_fields['pop'] AS pop, country, custom_fields['city'] AS city, "
        "toFloat64(`_cf_rtt_min`) AS rtt_min, toFloat64(`_cf_tcp_rtt`) AS tcp_rtt, "
        "`_cf_lat` AS lat, `_cf_lon` AS lon, "
        f"toInt64(`_cf_asn`) AS asn, {_POP_LAT} AS pop_lat, {_POP_LON} AS pop_lon "
        f"FROM {REQUEST_FACTS_V2_TABLE} WHERE __WHERE__ AND `_cf_rtt_min` > 0)"
    )


@dataclass(frozen=True)
class _Scope:
    service_id: str
    start: datetime
    end: datetime
    where: str
    params: dict[str, Any]
    filtered: bool
    table: str = REQUEST_FACTS_TABLE


def _scope(service: HighScaleService, req: Any, start_time: str | None, end_time: str | None) -> _Scope:
    table = request_facts_read_table()
    start, end = parse_time_window(start_time, end_time)
    filter_sql, filter_params = _build_clickhouse_filters(
        getattr(req, "filters", None) or {}, service_id=service.service_id, table=table
    )
    fence_sql = visible_publication_fence_sql(
        "request", client=service.client, service_id=service.service_id, table=table
    )
    where = (
        f"service_id={{service_id:String}} AND {fence_sql} "
        "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)} "
        f"AND {filter_sql}"
    )
    return _Scope(
        service_id=service.service_id,
        start=start,
        end=end,
        where=where,
        params={"service_id": service.service_id, "start": start, "end": end, **filter_params},
        filtered=filter_sql != "1=1",
        table=table,
    )


def _run(
    service: HighScaleService,
    scope: _Scope,
    tag: str,
    sql: str,
    **extra: Any,
) -> list[dict[str, Any]]:
    eff_source: Literal["fact", "projection"] = (
        "projection"
        if tag in {"ngwaf_bots", "ngwaf_verified_bots_ts", "ngwaf_combined", "top_bots_ua"} and not scope.filtered
        else "fact"
    )
    is_real_ch = is_real_clickhouse_client(service.client)
    rendered = sql.replace(_WHERE, scope.where)
    if is_real_ch and eff_source == "fact" and "PREWHERE" not in rendered and "ARRAY JOIN" not in rendered:
        rendered = rendered.replace(f"FROM {scope.table} WHERE ", f"FROM {scope.table} PREWHERE ")
    with clickhouse_source(eff_source):
        return service.client.execute(f"/* hs_security:{tag} */ {rendered}", {**scope.params, **extra})


def _sec_iso(ts: Any) -> str | None:
    return safe_iso(datetime.fromtimestamp(int(ts), UTC).replace(tzinfo=None))


def _bucket_seconds(req: Any) -> int:
    return max(1, int(getattr(req, "bucket_seconds", 300) or 300))


def _bucket_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return shape_security_bucket_rows(rows)


_PROXY_TYPE_DECODE: dict[str, str] = _VCL_ENUM_DECODE_MAP["p_type"]


def _normalize_proxy_type(raw: Any) -> str:
    s = str(raw or "")
    return _PROXY_TYPE_DECODE.get(s, s)


_SECURITY_BREAKDOWNS_PATH = Path(__file__).resolve().parents[2] / "catalog_data" / "security_breakdowns.json"
_SECURITY_BREAKDOWN_PYTHON_META: dict[str, tuple[str, Callable[[Any, Any, int, int], dict[str, Any]]]] = {
    "tls_fingerprints": (
        "fp",
        lambda key, ip_cnt, req_cnt, _tot: shape_security_fingerprint_row(key, ip_cnt, req_cnt),
    ),
    "tls_ciphers": ("cipher", shape_security_cipher_row),
}


def _load_security_breakdown_specs() -> dict[str, DimensionBreakdownSpec]:
    data = json.loads(_SECURITY_BREAKDOWNS_PATH.read_text(encoding="utf-8"))
    specs: dict[str, DimensionBreakdownSpec] = {}
    for entry in data["specs"]:
        section = str(entry["section"])
        kind_tag, shaper = _SECURITY_BREAKDOWN_PYTHON_META[section]
        specs[section] = DimensionBreakdownSpec(
            section=section,
            cf_key=str(entry["field"]),
            key_alias=str(entry["key_field"]),
            kind_tag=kind_tag,
            shaper=shaper,
            limit=int(entry["limit"]),
            include_uniq_ip=bool(entry["include_uniq_ip"]),
            include_share_pct=bool(entry["include_share_pct"]),
            tie_break_asc=bool(entry["tie_break_asc"]),
        )
    return specs


SECURITY_BREAKDOWN_SPECS: dict[str, DimensionBreakdownSpec] = _load_security_breakdown_specs()


def _run_breakdown(
    service: HighScaleService,
    scope: _Scope,
    spec: DimensionBreakdownSpec,
    *,
    stride: int = 1,
) -> list[dict[str, Any]]:
    is_real_ch = is_real_clickhouse_client(service.client)
    sql = _weight_breakdown_sql(
        build_standalone_breakdown_sql(spec, is_real_ch=is_real_ch, table=scope.table),
        scope.table,
        coalesced=False,
    )
    pk_sample = _security_pk_sample_clause(scope, stride) if (is_real_ch and stride > 1) else ""
    eff_stride = stride if pk_sample else 1
    if pk_sample:
        sampled_sql = (
            sql.replace("WHERE __WHERE__", f"WHERE __WHERE__{pk_sample}", 1)
            if "ARRAY JOIN" in sql
            else sql.replace(
                f"FROM {scope.table} WHERE __WHERE__", f"FROM {scope.table} PREWHERE __WHERE__{pk_sample}", 1
            )
        )
        rows = _run(service, scope, spec.section, sampled_sql)
        if not rows:
            eff_stride = 1
            rows = _run(service, scope, spec.section, sql)
    else:
        rows = _run(service, scope, spec.section, sql)
    if eff_stride > 1:
        rows = [{**r, "request_count": int(round(float(r.get("request_count") or 0) * eff_stride))} for r in rows]
    else:
        rows = [{**r, "request_count": int(round(float(r.get("request_count") or 0)))} for r in rows]
    return shape_standalone_breakdown_rows(spec, rows)


def _tls_fingerprints(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    return _run_breakdown(service, scope, SECURITY_BREAKDOWN_SPECS["tls_fingerprints"])


def _tls_ciphers(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    return _run_breakdown(service, scope, SECURITY_BREAKDOWN_SPECS["tls_ciphers"])


def _agg_rollup_eligible(service: HighScaleService, scope: _Scope) -> bool:
    if not is_real_clickhouse_client(service.client) or scope.filtered or scope.start is None or scope.end is None:
        return False
    from backend.high_scale.value_rollup import split_minute_window

    int_start, int_end, _ = split_minute_window(scope.start, scope.end)
    return int_start < int_end


def _vb_agg_eligible(service: HighScaleService, scope: _Scope, bucket_seconds: int) -> bool:
    return _agg_rollup_eligible(service, scope) and bucket_seconds >= 60 and bucket_seconds % 60 == 0


def _edge_ts_clause(edges: tuple[tuple[datetime, datetime], ...], params: dict[str, Any]) -> str:
    parts: list[str] = []
    for idx, (lo, hi) in enumerate(edges):
        lo_k, hi_k = f"edge_{idx}_s", f"edge_{idx}_e"
        params[lo_k] = lo
        params[hi_k] = hi
        parts.append(f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


def _int_agg_edge_clause(
    int_start: datetime,
    int_end: datetime,
    h_start: datetime,
    h_end: datetime,
    params: dict[str, Any],
) -> str | None:
    parts: list[str] = []
    if int_start < h_start:
        params["agg_l_s"] = int_start
        params["agg_l_e"] = h_start
        parts.append("(bucket_start >= {agg_l_s:DateTime64(3)} AND bucket_start < {agg_l_e:DateTime64(3)})")
    if h_end < int_end:
        params["agg_r_s"] = h_end
        params["agg_r_e"] = int_end
        parts.append("(bucket_start >= {agg_r_s:DateTime64(3)} AND bucket_start < {agg_r_e:DateTime64(3)})")
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


def _sec_agg_raw_edge_branches(
    scope: _Scope,
    wanted: tuple[str, ...],
    bs: int,
    fact_fence: str,
    edge_clause: str,
) -> list[str]:
    is_v2 = _is_v2_table(scope.table)
    w = _request_weight_expr(scope.table)
    base_where = f"service_id={{service_id:String}} AND {fact_fence} AND {edge_clause}"
    branches: list[str] = []
    if "fingerprint_coverage" in wanted:
        sha_col = "`_cf_tls_ciphers_sha`" if is_v2 else "custom_fields['tls_ciphers_sha']"
        branches.append(
            f"SELECT 'cache' AS dimension, toUInt64(0) AS bucket_ts, '' AS key, "
            f"sum({w}) AS cnt, toFloat64(0) AS cnt2 FROM {scope.table} WHERE {base_where}"
        )
        branches.append(
            f"SELECT 'tls_ciphers_sha' AS dimension, toUInt64(0) AS bucket_ts, '' AS key, "
            f"sumIf({w}, {sha_col} != '') AS cnt, toFloat64(0) AS cnt2 FROM {scope.table} WHERE {base_where}"
        )
    if "proxy_dist" in wanted:
        p_col = "`_cf_p_type`" if is_v2 else "custom_fields['p_type']"
        branches.append(
            f"SELECT 'p_type' AS dimension, toUInt64(0) AS bucket_ts, {p_col} AS key, "
            f"sum({w}) AS cnt, toFloat64(0) AS cnt2 FROM {scope.table} "
            f"WHERE {base_where} AND {p_col} != '' GROUP BY key"
        )
    if "ipv6_adoption" in wanted:
        branches.append(
            f"SELECT 'is_ipv6' AS dimension, toUInt64(toUnixTimestamp(toStartOfHour(event_timestamp))) AS bucket_ts, "
            f"'' AS key, sumIf({w}, {_is_ipv6_expr(scope.table)}) AS cnt, "
            f"sumIf({w}, {_ipv6_observed_expr(scope.table)}) AS cnt2 FROM {scope.table} "
            f"WHERE {base_where} GROUP BY bucket_ts"
        )
    if "verified_bots_ts" in wanted:
        waf_col = "`_cf_waf_sig`" if is_v2 else "custom_fields['waf_sig']"
        branches.append(
            f"SELECT 'waf_sig_ind' AS dimension, "
            f"toUInt64(intDiv(toUnixTimestamp(event_timestamp), {bs}) * {bs}) AS bucket_ts, "
            f"substring(tag, length('VERIFIED-BOT.') + 1) AS key, sum({w}) AS cnt, toFloat64(0) AS cnt2 "
            f"FROM {scope.table} ARRAY JOIN arrayMap(x -> trim(x), splitByChar(',', {waf_col})) AS tag "
            f"WHERE {base_where} AND positionCaseInsensitive({waf_col}, 'VERIFIED-BOT.') > 0 "
            "AND startsWith(lower(tag), 'verified-bot.') AND length(tag) > length('VERIFIED-BOT.') "
            "GROUP BY bucket_ts, key"
        )
    return branches


def _vb_hourly_eligible(bucket_seconds: int) -> bool:
    return bucket_seconds >= 3600 and bucket_seconds % 3600 == 0


def _query_sec_agg_rollup(
    service: HighScaleService,
    scope: _Scope,
    wanted: tuple[str, ...],
    *,
    bucket_seconds: int = 3600,
    tag: str = "security_agg_rollup",
    include_total_rows: bool = False,
) -> dict[str, Any]:
    from backend.high_scale.aggregate_query import (
        _CLEAN_PAIRS_REF,
        _hourly_rollup_plan_cte,
        _hourly_rollup_v2_sql,
        _resolve_hourly_rollup_plan,
        can_use_hourly_rollup,
        hourly_rollup_params,
        hourly_rollup_sql,
    )

    want_fp = "fingerprint_coverage" in wanted
    want_proxy = "proxy_dist" in wanted
    want_ipv6 = "ipv6_adoption" in wanted
    want_vb = "verified_bots_ts" in wanted
    bs = max(1, int(bucket_seconds))

    dims: list[str] = []
    pred_parts: list[str] = []
    if want_fp:
        dims.extend(("cache", "tls_ciphers_sha"))
        pred_parts.append("dimension = 'cache'")
        pred_parts.append("(dimension = 'tls_ciphers_sha' AND value != '')")
    if want_proxy:
        dims.append("p_type")
        pred_parts.append("(dimension = 'p_type' AND value != '')")
    if want_ipv6:
        dims.append("is_ipv6")
        pred_parts.append("dimension = 'is_ipv6'")
    if want_vb:
        dims.append("waf_sig_ind")
        pred_parts.append(f"(dimension = 'waf_sig_ind' AND {_VB_PREFIX_PRED})")

    dim_list = ", ".join(f"'{d}'" for d in dims)
    where_filter = (
        f"dimension IN ({dim_list}) AND ({' OR '.join(pred_parts)})"
        if (want_fp or want_proxy or want_vb)
        else f"dimension IN ({dim_list})"
    )

    bucket_arms: list[str] = []
    if want_ipv6:
        bucket_arms.append("dimension = 'is_ipv6', toUInt64(toUnixTimestamp(toStartOfHour(bucket_start)))")
    if want_vb:
        bucket_arms.append(f"dimension = 'waf_sig_ind', toUInt64(intDiv(toUnixTimestamp(bucket_start), {bs}) * {bs})")
    bucket_expr = f"multiIf({', '.join(bucket_arms)}, toUInt64(0))" if bucket_arms else "toUInt64(0)"

    key_arms: list[str] = []
    if want_proxy:
        key_arms.append("dimension = 'p_type', value")
    if want_vb:
        key_arms.append("dimension = 'waf_sig_ind', substring(value, length('VERIFIED-BOT.') + 1)")
    key_expr = f"multiIf({', '.join(key_arms)}, '')" if key_arms else "''"

    cnt_expr = (
        f"sumIf({_REQUEST_AGG_WEIGHT}, dimension != 'is_ipv6' OR {_IS_IPV6_VALUE})"
        if want_ipv6
        else f"sum({_REQUEST_AGG_WEIGHT})"
    )
    cnt2_expr = (
        f"sumIf({_REQUEST_AGG_WEIGHT}, dimension = 'is_ipv6' AND {_IPV6_OBSERVED_VALUE})"
        if want_ipv6
        else "toFloat64(0)"
    )
    select_sql = f"dimension, {bucket_expr} AS bucket_ts, {key_expr} AS key, {cnt_expr} AS cnt, {cnt2_expr} AS cnt2"

    from backend.high_scale.value_rollup import split_minute_window

    agg_table = request_aggregates_read_table()
    agg_fence = visible_publication_fence_sql("request_aggregate", client=service.client, service_id=service.service_id)
    int_start, int_end, edges = split_minute_window(scope.start, scope.end)
    allow_hourly = (not want_vb) or _vb_hourly_eligible(bs)
    hourly_bounds = can_use_hourly_rollup(service.client, "request", int_start, int_end) if allow_hourly else None
    extra_params: dict[str, Any] = {}
    cte_prefix = ""
    if hourly_bounds is not None:
        h_start, h_end = hourly_bounds
        agg_edge_clause = _int_agg_edge_clause(int_start, int_end, h_start, h_end, extra_params)
        plan = _resolve_hourly_rollup_plan(
            service.client,
            service.service_id,
            h_start,
            h_end,
            query_tag=f"hs_security:{tag}_plan",
        )
        cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
        union_sql = (
            _hourly_rollup_v2_sql(
                select=select_sql,
                where=where_filter,
                group_by="dimension, bucket_ts, key",
                plan=plan,
                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
            if plan is not None
            else hourly_rollup_sql(
                service.client,
                service.service_id,
                select=select_sql,
                where=where_filter,
                group_by="dimension, bucket_ts, key",
            )
        )
        if agg_edge_clause is not None:
            union_sql += (
                f" UNION ALL SELECT {select_sql} FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND {where_filter} "
                f"AND {agg_edge_clause} AND {agg_fence} "
                "GROUP BY dimension, bucket_ts, key"
            )
        extra_params.update(hourly_rollup_params(h_start, h_end))
    else:
        extra_params["int_start"] = int_start
        extra_params["int_end"] = int_end
        union_sql = (
            f"SELECT {select_sql} FROM {agg_table} "
            f"WHERE service_id={{service_id:String}} AND {where_filter} "
            "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
            f"AND {agg_fence} GROUP BY dimension, bucket_ts, key"
        )
    if edges:
        fact_fence = visible_publication_fence_sql(
            "request", client=service.client, service_id=service.service_id, table=scope.table
        )
        edge_clause = _edge_ts_clause(edges, extra_params)
        raw_branches = _sec_agg_raw_edge_branches(scope, wanted, bs, fact_fence, edge_clause)
        if raw_branches:
            union_sql = f"{union_sql} UNION ALL {' UNION ALL '.join(raw_branches)}"
        sql = (
            f"{cte_prefix}SELECT dimension, bucket_ts, key, sum(cnt) AS cnt, sum(cnt2) AS cnt2 "
            f"FROM ({union_sql}) GROUP BY dimension, bucket_ts, key ORDER BY dimension, bucket_ts, key"
        )
    elif hourly_bounds is not None:
        sql = (
            f"{cte_prefix}SELECT dimension, bucket_ts, key, sum(cnt) AS cnt, sum(cnt2) AS cnt2 "
            f"FROM ({union_sql}) GROUP BY dimension, bucket_ts, key ORDER BY dimension, bucket_ts, key"
        )
    else:
        sql = f"{union_sql} ORDER BY dimension, bucket_ts, key"

    with clickhouse_source("mixed" if edges else "projection"):
        rows = service.client.execute(f"/* hs_security:{tag} */ {sql}", {**scope.params, **extra_params})

    total_rows = 0.0
    saw_cache = False
    tls_pop = 0.0
    p_counts: dict[str, float] = defaultdict(float)
    ipv6_by_hour: dict[int, list[float]] = {}
    vb_counts: dict[tuple[int, str], float] = defaultdict(float)
    for r in rows:
        dim = str(r.get("dimension") or "")
        cnt = float(r.get("cnt") or 0.0)
        if dim == "cache":
            saw_cache = True
            total_rows += cnt
        elif dim == "tls_ciphers_sha":
            tls_pop += cnt
        elif dim == "p_type":
            p_type = _normalize_proxy_type(r.get("key"))
            if p_type:
                p_counts[p_type] += cnt
        elif dim == "is_ipv6":
            cnt2 = float(r.get("cnt2") or 0.0)
            if cnt2 > 0:
                hr_ts = int(r.get("bucket_ts") or 0)
                acc = ipv6_by_hour.setdefault(hr_ts, [0.0, 0.0])
                acc[0] += cnt
                acc[1] += cnt2
        elif dim == "waf_sig_ind":
            bt = str(r.get("key") or "")
            if bt and cnt > 0:
                vb_counts[(int(r.get("bucket_ts") or 0), bt)] += cnt

    out: dict[str, Any] = {}
    if want_fp:
        out["fingerprint_coverage"] = {"tls_ciphers_sha": (tls_pop / total_rows) if total_rows > 0 else 0.0}
        if include_total_rows and (saw_cache or not rows):
            out["_total_rows"] = int(round(total_rows))
    if want_proxy:
        out["proxy_dist"] = [
            {"type": k, "count": int(round(v))}
            for k, v in sorted(p_counts.items(), key=lambda kv: kv[1], reverse=True)
            if v > 0
        ]
    if want_ipv6:
        out["ipv6_adoption"] = [
            {"time": _sec_iso(hr_ts), "pct": ipv6_cnt * 100.0 / tot_cnt}
            for hr_ts, (ipv6_cnt, tot_cnt) in sorted(ipv6_by_hour.items())
        ]
    if want_vb:
        out["verified_bots_ts"] = [
            {"time": _sec_iso(ts), "bot_type": bt, "count": int(round(cnt))}
            for (ts, bt), cnt in sorted(vb_counts.items())
        ]
    return out


def _sec_combined_agg_rollup(
    service: HighScaleService,
    scope: _Scope,
    wanted: tuple[str, ...],
    sec_base_key: str | None,
    *,
    bucket_seconds: int = 3600,
    include_total_rows: bool = False,
) -> dict[str, Any]:
    bundle = _query_sec_agg_rollup(
        service,
        scope,
        wanted,
        bucket_seconds=bucket_seconds,
        include_total_rows=include_total_rows,
    )
    total_rows = bundle.pop("_total_rows", None)
    _populate_sec_memo_bundle(sec_base_key, bundle)
    if include_total_rows and total_rows is not None:
        bundle["_total_rows"] = total_rows
    return bundle


def _fingerprint_coverage(service: HighScaleService, scope: _Scope) -> dict[str, float]:
    if _agg_rollup_eligible(service, scope):
        return _query_sec_agg_rollup(service, scope, ("fingerprint_coverage",), tag="fingerprint_coverage")[
            "fingerprint_coverage"
        ]
    w = _request_weight_expr(scope.table)
    rows = _run(
        service,
        scope,
        "fingerprint_coverage",
        f"SELECT sum({w}) AS total_rows, sumIf({w}, custom_fields['tls_ciphers_sha'] != '') AS populated "
        f"FROM {scope.table} WHERE __WHERE__",
    )
    total = float(rows[0]["total_rows"] or 0.0) if rows else 0.0
    return {"tls_ciphers_sha": (float(rows[0]["populated"] or 0.0) / total) if rows and total > 0 else 0.0}


def _req_size_dist(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    case = _bucket_case("h", _REQ_HEADER_BUCKETS, _REQ_HEADER_LAST)
    w = _request_weight_expr(scope.table)
    return _bucket_rows(
        _run(
            service,
            scope,
            "req_size_dist",
            f"SELECT {case} AS bucket, toUInt64(round(sum(_w))) AS count, min(h) AS min_val FROM "
            f"(SELECT {_req_header_bytes_expr(scope.table)} AS h, {w} AS _w FROM {scope.table} WHERE __WHERE__) "
            "WHERE h IS NOT NULL GROUP BY bucket ORDER BY min_val",
        )
    )


def _top_ips_header(service: HighScaleService, scope: _Scope, mask_ips: bool) -> list[dict[str, Any]]:
    if _is_v2_table(scope.table):
        sql = (
            "SELECT ip, max(h) AS max_header FROM "
            f"(SELECT {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip, toUInt64(`_cf_req_header_bytes`) AS h "
            f"FROM {scope.table} WHERE __WHERE__ AND isNotNull(client_ip) AND isNotNull(`_cf_req_header_bytes`)) "
            "WHERE h IS NOT NULL GROUP BY ip ORDER BY max_header DESC LIMIT 10"
        )
    else:
        sql = (
            "SELECT client_ip AS ip, max(h) AS max_header FROM "
            f"(SELECT client_ip, toUInt64OrNull(custom_fields['req_header_bytes']) AS h FROM {scope.table} "
            "WHERE __WHERE__ AND client_ip != '' AND custom_fields['req_header_bytes'] != '') "
            "WHERE h IS NOT NULL GROUP BY ip ORDER BY max_header DESC LIMIT 10"
        )
    rows = _run(service, scope, "top_ips_header", sql)
    return [shape_security_top_ip_header_row(r["ip"], r["max_header"], mask_ips=mask_ips) for r in rows]


def _conn_reuse_dist(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    case = _bucket_case("c", _CONN_REUSE_BUCKETS, _CONN_REUSE_LAST)
    w = _request_weight_expr(scope.table)
    return _bucket_rows(
        _run(
            service,
            scope,
            "conn_reuse_dist",
            f"SELECT {case} AS bucket, toUInt64(round(sum(_w))) AS count, min(c) AS min_val FROM "
            f"(SELECT {_conn_requests_expr(scope.table)} AS c, {w} AS _w FROM {scope.table} WHERE __WHERE__) "
            "WHERE c IS NOT NULL AND c > 0 GROUP BY bucket ORDER BY min_val",
        )
    )


def _ipv6_adoption(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    if _agg_rollup_eligible(service, scope):
        return _query_sec_agg_rollup(service, scope, ("ipv6_adoption",), tag="ipv6_adoption")["ipv6_adoption"]
    w = _request_weight_expr(scope.table)
    rows = _run(
        service,
        scope,
        "ipv6_adoption",
        "SELECT toUnixTimestamp(toStartOfHour(event_timestamp)) AS bucket_ts, "
        f"sumIf({w}, {_is_ipv6_expr(scope.table)}) * 100.0 / nullIf(sumIf({w}, {_ipv6_observed_expr(scope.table)}), 0) AS pct "
        f"FROM {scope.table} WHERE __WHERE__ GROUP BY bucket_ts ORDER BY bucket_ts",
    )
    return [{"time": _sec_iso(r["bucket_ts"]), "pct": float(r["pct"])} for r in rows if r["pct"] is not None]


def _proxy_dist(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    if _agg_rollup_eligible(service, scope):
        return _query_sec_agg_rollup(service, scope, ("proxy_dist",), tag="proxy_dist")["proxy_dist"]
    w = _request_weight_expr(scope.table)
    rows = _run(
        service,
        scope,
        "proxy_dist",
        f"SELECT custom_fields['p_type'] AS type, sum({w}) AS count FROM {scope.table} "
        "WHERE __WHERE__ AND custom_fields['p_type'] != '' GROUP BY type ORDER BY count DESC",
    )
    merged: dict[str, float] = defaultdict(float)
    for r in rows:
        p_type = _normalize_proxy_type(r["type"])
        if p_type:
            merged[p_type] += float(r["count"] or 0.0)
    return [
        {"type": k, "count": int(round(v))}
        for k, v in sorted(merged.items(), key=lambda kv: kv[1], reverse=True)
        if v > 0
    ]


def _verified_bots_ts(service: HighScaleService, scope: _Scope, bucket_seconds: int) -> list[dict[str, Any]]:
    if _vb_agg_eligible(service, scope, bucket_seconds):
        return _query_sec_agg_rollup(
            service,
            scope,
            ("verified_bots_ts",),
            bucket_seconds=bucket_seconds,
            tag="verified_bots_ts",
        )["verified_bots_ts"]
    w = _request_weight_expr(scope.table)
    rows = _run(
        service,
        scope,
        "verified_bots_ts",
        f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
        f"substring(tag, length('VERIFIED-BOT.') + 1) AS bot_type, sum({w}) AS count "
        f"FROM {scope.table} ARRAY JOIN arrayMap(x -> trim(x), splitByChar(',', custom_fields['waf_sig'])) AS tag "
        "WHERE __WHERE__ AND positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0 "
        "AND startsWith(lower(tag), 'verified-bot.') AND length(tag) > length('VERIFIED-BOT.') "
        "GROUP BY bucket_ts, bot_type ORDER BY bucket_ts, bot_type",
    )
    return [
        {"time": _sec_iso(r["bucket_ts"]), "bot_type": r["bot_type"], "count": int(round(float(r["count"] or 0.0)))}
        for r in rows
    ]


_NGWAF_PROJECTION_WHERE = (
    f"service_id={{service_id:String}} AND {visible_publication_fence_sql('security_dimensions')} AND dimension='ngwaf_bot' "
    "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
)

_UA_PROJECTION_WHERE = (
    f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} AND dimension='ua' "
    "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
)


def _ngwaf_workspace_id(service: HighScaleService) -> str | None:
    try:
        from backend import config as svcconfig

        ws = svcconfig.get_ngwaf_workspace_id(service.service_id)
        return str(ws) if ws else None
    except Exception:
        return None


def _ngwaf_configured(service: HighScaleService) -> bool:
    return bool(_ngwaf_workspace_id(service))


def _resolve_unenriched_ngwaf_bots(
    service: HighScaleService,
    scope: _Scope,
    bucket_seconds: int,
) -> tuple[dict[str, int], dict[str, str], dict[str, str], list[dict[str, Any]]]:
    """Resolve VERIFIED-BOT rows missing ``custom_fields['ngwaf_bot']`` via Postgres ``ngwaf_bots``."""
    bot_totals: dict[str, float] = defaultdict(float)
    bot_wk: dict[str, str] = {}
    bot_cat: dict[str, str] = {}
    ts_buckets: dict[tuple[int, str], float] = defaultdict(float)
    ws_id = _ngwaf_workspace_id(service)
    if not ws_id or not is_real_clickhouse_client(service.client):
        return {}, bot_wk, bot_cat, []

    is_v2 = _is_v2_table(scope.table)
    waf_req_id_col = "`_cf_waf_req_id`" if is_v2 else "custom_fields['waf_req_id']"
    ngwaf_bot_col = "`_cf_ngwaf_bot`" if is_v2 else "custom_fields['ngwaf_bot']"
    waf_sig_col = "`_cf_waf_sig`" if is_v2 else "custom_fields['waf_sig']"
    unenriched_sql = (
        f"SELECT intDiv(toUnixTimestamp(event_timestamp), {int(bucket_seconds)}) * {int(bucket_seconds)} AS bucket_ts, "
        f"{waf_req_id_col} AS waf_req_id, sum({_request_weight_expr(scope.table)}) AS cnt, "
        "min(toUnixTimestamp(event_timestamp)) AS min_epoch, "
        "max(toUnixTimestamp(event_timestamp)) AS max_epoch "
        f"FROM {scope.table} WHERE __WHERE__ AND {ngwaf_bot_col} = '' "
        f"AND position({waf_sig_col}, 'VERIFIED-BOT') > 0 "
        "GROUP BY bucket_ts, waf_req_id"
    )
    unenriched = _run(service, scope, "ngwaf_unenriched", unenriched_sql)
    if not unenriched:
        return {}, bot_wk, bot_cat, []

    req_ids = sorted({str(r.get("waf_req_id") or "") for r in unenriched if r.get("waf_req_id")})
    missing_rows = [r for r in unenriched if not r.get("waf_req_id")]
    has_missing_req_id = bool(missing_rows)

    from backend.core.metadata import base as pg_connection

    try:
        pconn = pg_connection.get_pg_readonly_connection()
    except Exception:
        return {}, bot_wk, bot_cat, []

    try:
        resolved_req_ids: set[str] = set()
        if req_ids:
            bot_map: dict[str, tuple[str, str, str]] = {}
            chunk_size = 1000
            for i in range(0, len(req_ids), chunk_size):
                chunk = req_ids[i : i + chunk_size]
                placeholders = ",".join("?" for _ in chunk)
                cur = pconn.execute(
                    f"SELECT waf_req_id, bot_name, category, wellknown_bot_name "
                    f"FROM ngwaf_bots WHERE waf_req_id IN ({placeholders}) AND bot_name IS NOT NULL",
                    chunk,
                )
                for row in cur.fetchall():
                    rid = row["waf_req_id"] if isinstance(row, Mapping) else row[0]
                    bname = row["bot_name"] if isinstance(row, Mapping) else row[1]
                    bcat = (row["category"] if isinstance(row, Mapping) else row[2]) or ""
                    bwk = (row["wellknown_bot_name"] if isinstance(row, Mapping) else row[3]) or ""
                    if bname:
                        bot_map[str(rid)] = (str(bname), str(bcat), str(bwk))
            for r in unenriched:
                rid = str(r.get("waf_req_id") or "")
                if rid and rid in bot_map:
                    resolved_req_ids.add(rid)
                    bname, bcat, bwk = bot_map[rid]
                    cnt = float(r.get("cnt") or 0.0)
                    bts = int(r.get("bucket_ts") or 0)
                    bot_totals[bname] += cnt
                    if bwk and bname not in bot_wk:
                        bot_wk[bname] = bwk
                    if bcat and bname not in bot_cat:
                        bot_cat[bname] = bcat
                    ts_buckets[(bts, bname)] += cnt

        if has_missing_req_id and not scope.filtered and scope.start is not None and scope.end is not None:
            missing_epochs = [
                int(r[k]) for r in missing_rows for k in ("min_epoch", "max_epoch") if r.get(k) is not None
            ]
            q_start = (
                max(scope.start, datetime.fromtimestamp(min(missing_epochs), tz=UTC)) if missing_epochs else scope.start
            )
            q_end = (
                min(scope.end, datetime.fromtimestamp(max(missing_epochs) + 1, tz=UTC)) if missing_epochs else scope.end
            )
            if q_end <= q_start:
                q_start, q_end = scope.start, scope.end
            start_iso = q_start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            end_pad_iso = (q_end + timedelta(hours=2)).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            end_iso = q_end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            cur = pconn.execute(
                "SELECT bot_name, category, wellknown_bot_name, COALESCE(event_timestamp, synced_at) AS ts_raw, waf_req_id "
                "FROM ngwaf_bots "
                "WHERE bot_name IS NOT NULL AND bot_name != '' "
                "AND (workspace_id = ? OR workspace_id IS NULL) "
                "AND ((event_timestamp IS NOT NULL AND event_timestamp >= ? AND event_timestamp < ?) "
                "OR (event_timestamp IS NULL AND synced_at >= ? AND synced_at < ?))",
                (ws_id, start_iso, end_iso, start_iso, end_pad_iso),
            )
            start_epoch = int(scope.start.timestamp())
            end_epoch = max(start_epoch, int(scope.end.timestamp()) - 1)
            for row in cur.fetchall():
                rid_pg = row.get("waf_req_id") if isinstance(row, Mapping) else (row[4] if len(row) > 4 else None)
                if rid_pg and str(rid_pg) in resolved_req_ids:
                    continue
                bname = str((row["bot_name"] if isinstance(row, Mapping) else row[0]) or "")
                if not bname:
                    continue
                bcat = str((row["category"] if isinstance(row, Mapping) else row[1]) or "")
                bwk = str((row["wellknown_bot_name"] if isinstance(row, Mapping) else row[2]) or "")
                ts_raw = str((row["ts_raw"] if isinstance(row, Mapping) else row[3]) or "")
                try:
                    dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    epoch = max(start_epoch, min(end_epoch, int(dt.timestamp())))
                except Exception:
                    epoch = start_epoch
                bts = (epoch // bucket_seconds) * bucket_seconds
                bot_totals[bname] += 1
                if bwk and bname not in bot_wk:
                    bot_wk[bname] = bwk
                if bcat and bname not in bot_cat:
                    bot_cat[bname] = bcat
                ts_buckets[(bts, bname)] += 1
    except Exception:
        pass
    finally:
        pconn.close()

    ts_rows = [
        {"time": _sec_iso(bts), "bot_name": bname, "count": int(round(cnt))}
        for (bts, bname), cnt in sorted(ts_buckets.items())
    ]
    return {k: int(round(v)) for k, v in bot_totals.items()}, bot_wk, bot_cat, ts_rows


def _ngwaf_summary(service: HighScaleService, scope: _Scope, limit: int | None = None) -> list[dict[str, Any]]:
    from backend.high_scale.value_rollup import split_minute_window

    w = _request_weight_expr(scope.table)
    is_v2 = _is_v2_table(scope.table)
    bot_col = "`_cf_ngwaf_bot`" if is_v2 else "custom_fields['ngwaf_bot']"
    wk_col = "`_cf_ngwaf_wellknown_bot`" if is_v2 else "custom_fields['ngwaf_wellknown_bot']"
    cat_col = "`_cf_ngwaf_bot_category`" if is_v2 else "custom_fields['ngwaf_bot_category']"
    suffix = f" LIMIT {int(limit)}" if limit is not None else ""
    extra_params: dict[str, Any] = {}
    if scope.filtered:
        sql = (
            f"SELECT {bot_col} AS bot_name, "
            f"anyIf({wk_col}, {wk_col} != '') AS wk_name, "
            f"anyIf({cat_col}, {cat_col} != '') AS bot_cat, "
            f"sum({w}) AS request_count FROM {scope.table} WHERE __WHERE__ AND {bot_col} != '' "
            f"GROUP BY bot_name ORDER BY request_count DESC{suffix}"
        )
    else:
        int_start, int_end, edges = split_minute_window(scope.start, scope.end)
        if not edges:
            sql = (
                "SELECT value AS bot_name, anyIf(wellknown_bot_name, wellknown_bot_name != '') AS wk_name, "
                f"anyIf(bot_category, bot_category != '') AS bot_cat, sum({_SEC_DIM_WEIGHT}) AS request_count "
                f"FROM security_minute_dimensions WHERE {_NGWAF_PROJECTION_WHERE} GROUP BY bot_name ORDER BY request_count DESC{suffix}"
            )
        elif int_start >= int_end:
            sql = (
                f"SELECT {bot_col} AS bot_name, "
                f"anyIf({wk_col}, {wk_col} != '') AS wk_name, "
                f"anyIf({cat_col}, {cat_col} != '') AS bot_cat, "
                f"sum({w}) AS request_count FROM {scope.table} WHERE __WHERE__ AND {bot_col} != '' "
                f"GROUP BY bot_name ORDER BY request_count DESC{suffix}"
            )
        else:
            extra_params["int_start"] = int_start
            extra_params["int_end"] = int_end
            edge_clause = _edge_ts_clause(edges, extra_params)
            fact_fence = visible_publication_fence_sql(
                "request", client=service.client, service_id=service.service_id, table=scope.table
            )
            sql = (
                "SELECT bot_name, anyIf(wk_name, wk_name != '') AS wk_name, "
                "anyIf(bot_cat, bot_cat != '') AS bot_cat, sum(req_cnt) AS request_count FROM ("
                "SELECT value AS bot_name, wellknown_bot_name AS wk_name, bot_category AS bot_cat, "
                f"toFloat64({_SEC_DIM_WEIGHT}) AS req_cnt FROM security_minute_dimensions "
                f"WHERE service_id={{service_id:String}} AND {visible_publication_fence_sql('security_dimensions')} "
                "AND dimension='ngwaf_bot' AND bucket_start >= {int_start:DateTime64(3)} "
                "AND bucket_start < {int_end:DateTime64(3)} "
                "UNION ALL "
                f"SELECT {bot_col} AS bot_name, {wk_col} AS wk_name, "
                f"{cat_col} AS bot_cat, {w} AS req_cnt FROM {scope.table} "
                f"WHERE service_id={{service_id:String}} AND {fact_fence} AND {edge_clause} "
                f"AND {bot_col} != ''"
                f") GROUP BY bot_name ORDER BY request_count DESC{suffix}"
            )
    rows = [
        {**r, "request_count": int(round(float(r.get("request_count") or 0.0)))}
        for r in _run(service, scope, "ngwaf_bots", sql, **extra_params)
    ]
    if is_real_clickhouse_client(service.client):
        fb_totals, fb_wk, fb_cat, _ = _resolve_unenriched_ngwaf_bots(service, scope, 3600)
        if fb_totals:
            merged: dict[str, dict[str, Any]] = {str(r["bot_name"]): dict(r) for r in rows if r.get("bot_name")}
            for bname, cnt in fb_totals.items():
                if bname in merged:
                    merged[bname]["request_count"] = int(merged[bname].get("request_count") or 0) + cnt
                else:
                    merged[bname] = {
                        "bot_name": bname,
                        "wk_name": fb_wk.get(bname, ""),
                        "bot_cat": fb_cat.get(bname, ""),
                        "request_count": cnt,
                    }
            rows = sorted(merged.values(), key=lambda x: int(x.get("request_count") or 0), reverse=True)
            if limit is not None:
                rows = rows[: int(limit)]
    return rows


def _ngwaf_verified_bots(service: HighScaleService, scope: _Scope) -> list[dict[str, Any]]:
    return [
        shape_security_ngwaf_bot_row(r["bot_name"], r["wk_name"], r["bot_cat"], r["request_count"])
        for r in _ngwaf_summary(service, scope)
    ]


def _ngwaf_verified_bots_ts(service: HighScaleService, scope: _Scope, bucket_seconds: int) -> list[dict[str, Any]]:
    from backend.high_scale.value_rollup import split_minute_window

    w = _request_weight_expr(scope.table)
    bot_col = "`_cf_ngwaf_bot`" if _is_v2_table(scope.table) else "custom_fields['ngwaf_bot']"
    extra_params: dict[str, Any] = {}
    if scope.filtered:
        sql = (
            f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
            f"{bot_col} AS bot_name, sum({w}) AS count FROM {scope.table} "
            f"WHERE __WHERE__ AND {bot_col} != '' GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
        )
    else:
        int_start, int_end, edges = split_minute_window(scope.start, scope.end)
        if not edges:
            sql = (
                f"SELECT intDiv(toUnixTimestamp(bucket_start), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"value AS bot_name, sum({_SEC_DIM_WEIGHT}) AS count FROM security_minute_dimensions WHERE {_NGWAF_PROJECTION_WHERE} "
                "GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
        elif int_start >= int_end:
            sql = (
                f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"{bot_col} AS bot_name, sum({w}) AS count FROM {scope.table} "
                f"WHERE __WHERE__ AND {bot_col} != '' GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
        else:
            extra_params["int_start"] = int_start
            extra_params["int_end"] = int_end
            edge_clause = _edge_ts_clause(edges, extra_params)
            fact_fence = visible_publication_fence_sql(
                "request", client=service.client, service_id=service.service_id, table=scope.table
            )
            sql = (
                "SELECT bucket_ts, bot_name, sum(req_cnt) AS count FROM ("
                f"SELECT intDiv(toUnixTimestamp(bucket_start), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"value AS bot_name, toFloat64({_SEC_DIM_WEIGHT}) AS req_cnt FROM security_minute_dimensions "
                f"WHERE service_id={{service_id:String}} AND {visible_publication_fence_sql('security_dimensions')} "
                "AND dimension='ngwaf_bot' AND bucket_start >= {int_start:DateTime64(3)} "
                "AND bucket_start < {int_end:DateTime64(3)} "
                "UNION ALL "
                f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"{bot_col} AS bot_name, {w} AS req_cnt FROM {scope.table} "
                f"WHERE service_id={{service_id:String}} AND {fact_fence} AND {edge_clause} "
                f"AND {bot_col} != ''"
                ") GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
    out = [
        {"time": _sec_iso(r["bucket_ts"]), "bot_name": r["bot_name"], "count": int(round(float(r["count"] or 0.0)))}
        for r in _run(service, scope, "ngwaf_verified_bots_ts", sql, **extra_params)
    ]
    if is_real_clickhouse_client(service.client):
        _, _, _, fb_ts = _resolve_unenriched_ngwaf_bots(service, scope, bucket_seconds)
        if fb_ts:
            counts: dict[tuple[str, str], int] = {(r["time"], str(r["bot_name"])): int(r["count"]) for r in out}
            for r in fb_ts:
                k = (r["time"], str(r["bot_name"]))
                counts[k] = counts.get(k, 0) + int(r["count"])
            out = [{"time": t, "bot_name": b, "count": c} for (t, b), c in sorted(counts.items())]
    return out


def _wellknown_bots(service: HighScaleService, scope: _Scope, *, stride: int = 1) -> list[dict[str, Any]]:
    from backend.utils.bot_sources import build_well_known_bots_matcher, get_bot_regex_pattern

    is_real_ch = is_real_clickhouse_client(service.client)
    pk_sample = _security_pk_sample_clause(scope, stride) if (is_real_ch and stride > 1) else ""
    if is_real_ch and not scope.filtered and scope.start is not None and scope.end is not None:
        from backend.high_scale.aggregate_query import (
            _CLEAN_PAIRS_REF,
            _hourly_edge_time_clause,
            _hourly_rollup_plan_cte,
            _hourly_rollup_v2_sql,
            _resolve_hourly_rollup_plan,
            can_use_hourly_rollup,
            hourly_rollup_params,
            hourly_rollup_sql,
        )

        hourly_bounds = can_use_hourly_rollup(service.client, "request", scope.start, scope.end)
        agg_table = request_aggregates_read_table()
        if hourly_bounds is not None:
            h_start, h_end = hourly_bounds
            edge_clause = _hourly_edge_time_clause(scope.start, scope.end, h_start, h_end)
            plan = _resolve_hourly_rollup_plan(
                service.client,
                service.service_id,
                h_start,
                h_end,
                query_tag="hs_security:wellknown_bots_uas_plan",
            )
            cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
            ua_union = (
                _hourly_rollup_v2_sql(
                    select=f"value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt",
                    where="dimension='ua' AND value != ''",
                    group_by="ua",
                    plan=plan,
                    clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                )
                if plan is not None
                else hourly_rollup_sql(
                    service.client,
                    service.service_id,
                    select=f"value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt",
                    where="dimension='ua' AND value != ''",
                    group_by="ua",
                )
            )
            if edge_clause is not None:
                agg_fence = visible_publication_fence_sql(
                    "request_aggregate", client=service.client, service_id=service.service_id
                )
                ua_union += (
                    f" UNION ALL SELECT value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt FROM {agg_table} "
                    f"WHERE service_id={{service_id:String}} AND dimension='ua' AND value != '' AND {edge_clause} AND {agg_fence} "
                    "GROUP BY ua"
                )
            ua_rollup_rows = _run(
                service,
                scope,
                "wellknown_bots_uas",
                f"{cte_prefix}SELECT ua FROM ({ua_union}) GROUP BY ua ORDER BY sum(cnt) DESC, ua LIMIT 5000",
                **hourly_rollup_params(h_start, h_end),
            )
        else:
            from backend.high_scale.value_rollup import split_minute_window

            agg_fence = visible_publication_fence_sql(
                "request_aggregate", client=service.client, service_id=service.service_id
            )
            int_start, int_end, edges = split_minute_window(scope.start, scope.end)
            if not edges:
                ua_rollup_rows = _run(
                    service,
                    scope,
                    "wellknown_bots_uas",
                    f"SELECT value AS ua FROM {agg_table} "
                    "WHERE service_id={service_id:String} AND dimension='ua' AND value != '' "
                    "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
                    f"AND {agg_fence} GROUP BY ua ORDER BY sum({_REQUEST_AGG_WEIGHT}) DESC, ua LIMIT 5000",
                )
            elif int_start < int_end:
                ua_edge_params: dict[str, Any] = {"int_start": int_start, "int_end": int_end}
                raw_edge_clause = _edge_ts_clause(edges, ua_edge_params)
                fact_fence = visible_publication_fence_sql(
                    "request", client=service.client, service_id=service.service_id, table=scope.table
                )
                w = _request_weight_expr(scope.table)
                ua_rollup_rows = _run(
                    service,
                    scope,
                    "wellknown_bots_uas",
                    f"SELECT ua FROM ("
                    f"SELECT value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt FROM {agg_table} "
                    "WHERE service_id={service_id:String} AND dimension='ua' AND value != '' "
                    "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
                    f"AND {agg_fence} GROUP BY ua "
                    f"UNION ALL SELECT custom_fields['ua'] AS ua, sum({w}) AS cnt FROM {scope.table} "
                    f"WHERE service_id={{service_id:String}} AND {fact_fence} AND {raw_edge_clause} "
                    "AND custom_fields['ua'] != '' GROUP BY ua"
                    ") GROUP BY ua ORDER BY sum(cnt) DESC, ua LIMIT 5000",
                    **ua_edge_params,
                )
            else:
                ua_rollup_rows = []
        if ua_rollup_rows:
            matcher = build_well_known_bots_matcher()
            matching_uas = [str(r["ua"]) for r in ua_rollup_rows if r.get("ua") and matcher(str(r["ua"]))]
            if not matching_uas:
                return []
            capped_uas = matching_uas[:500]
            ua_params = {f"wkb_ua_{idx}": ua for idx, ua in enumerate(capped_uas)}
            in_list = ", ".join(f"{{{key}:String}}" for key in ua_params)

            is_v2 = _is_v2_table(scope.table)
            ip_sel = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip" if is_v2 else "client_ip AS ip"
            ip_non_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"

            def _wkb_rollup_sql(sample_clause: str) -> str:
                w = _request_weight_expr(scope.table)
                if is_v2:
                    inner = (
                        f"SELECT custom_fields['ua'] AS ua, client_ip AS _ip_k, sum({w}) AS cnt "
                        f"FROM {scope.table} "
                        f"PREWHERE __WHERE__{sample_clause} AND custom_fields['ua'] IN ({in_list}) "
                        f"WHERE {ip_non_empty} "
                        "GROUP BY ua, _ip_k ORDER BY cnt DESC LIMIT 10000"
                    )
                    return f"SELECT ua, {_format_v2_client_ip_sql('_ip_k')} AS ip, cnt FROM ({inner}) ORDER BY cnt DESC"
                return (
                    f"SELECT custom_fields['ua'] AS ua, {ip_sel}, sum({w}) AS cnt "
                    f"FROM {scope.table} "
                    f"PREWHERE __WHERE__{sample_clause} AND custom_fields['ua'] IN ({in_list}) "
                    f"WHERE {ip_non_empty} "
                    "GROUP BY ua, ip ORDER BY cnt DESC LIMIT 10000"
                )

            rows = _run(service, scope, "wellknown_bots", _wkb_rollup_sql(pk_sample), **ua_params)
            eff_stride = stride if pk_sample else 1
            if pk_sample and not rows:
                eff_stride = 1
                rows = _run(service, scope, "wellknown_bots", _wkb_rollup_sql(""), **ua_params)
            return summarize_wellknown_bot_rows(
                [(r["ua"], r["ip"], int(round(float(r["cnt"]) * eff_stride))) for r in rows]
            )
    pattern = get_bot_regex_pattern(500)
    prefilter = " AND match(custom_fields['ua'], {bot_pattern:String})" if pattern else ""
    is_v2 = _is_v2_table(scope.table)
    ip_sel = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip" if is_v2 else "client_ip AS ip"
    ip_non_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"

    def _wkb_fallback_sql(sample_clause: str) -> str:
        w = _request_weight_expr(scope.table)
        if is_v2:
            if is_real_ch:
                inner = (
                    f"SELECT custom_fields['ua'] AS ua, client_ip AS _ip_k, sum({w}) AS cnt FROM {scope.table} "
                    f"PREWHERE __WHERE__{sample_clause} AND custom_fields['ua'] != '' "
                    f"WHERE {ip_non_empty}{prefilter} "
                    "GROUP BY ua, _ip_k ORDER BY cnt DESC LIMIT 10000"
                )
            else:
                inner = (
                    f"SELECT custom_fields['ua'] AS ua, client_ip AS _ip_k, sum({w}) AS cnt FROM {scope.table} "
                    f"WHERE __WHERE__ AND custom_fields['ua'] != '' AND {ip_non_empty}{prefilter} "
                    "GROUP BY ua, _ip_k ORDER BY cnt DESC LIMIT 10000"
                )
            return f"SELECT ua, {_format_v2_client_ip_sql('_ip_k')} AS ip, cnt FROM ({inner}) ORDER BY cnt DESC"
        if is_real_ch:
            return (
                f"SELECT custom_fields['ua'] AS ua, {ip_sel}, sum({w}) AS cnt FROM {scope.table} "
                f"PREWHERE __WHERE__{sample_clause} AND custom_fields['ua'] != '' "
                f"WHERE {ip_non_empty}{prefilter} "
                "GROUP BY ua, ip ORDER BY cnt DESC LIMIT 10000"
            )
        return (
            f"SELECT custom_fields['ua'] AS ua, {ip_sel}, sum({w}) AS cnt FROM {scope.table} "
            f"WHERE __WHERE__ AND custom_fields['ua'] != '' AND {ip_non_empty}{prefilter} "
            "GROUP BY ua, ip ORDER BY cnt DESC LIMIT 10000"
        )

    bot_params = {"bot_pattern": pattern} if pattern else {}
    rows = _run(service, scope, "wellknown_bots", _wkb_fallback_sql(pk_sample), **bot_params)
    eff_stride = stride if pk_sample else 1
    if pk_sample and not rows:
        eff_stride = 1
        rows = _run(service, scope, "wellknown_bots", _wkb_fallback_sql(""), **bot_params)
    return summarize_wellknown_bot_rows([(r["ua"], r["ip"], int(round(float(r["cnt"]) * eff_stride))) for r in rows])


def _bot_efficiency(service: HighScaleService, scope: _Scope, *, stride: int = 1) -> list[dict[str, Any]]:
    from backend.repositories.security import summarize_bot_efficiency_rows

    is_real_ch = is_real_clickhouse_client(service.client)
    where_kw = "PREWHERE" if is_real_ch else "WHERE"
    uniq_fn = "uniqCombined64" if is_real_ch else "uniqExact"
    pk_sample = _security_pk_sample_clause(scope, stride) if (is_real_ch and stride > 1) else ""

    is_v2 = _is_v2_table(scope.table)
    ip_non_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    # ref_stem != '' already implies non-empty client_ip, so hashing native IPv6 skips per-row formatting.
    ip_sel = "client_ip AS ip"
    rb_expr = "ifNull(toInt64(`_cf_resp_bytes`), 0)" if is_v2 else "toInt64OrZero(custom_fields['resp_bytes'])"

    def _build_bot_eff_sql(sample_clause: str) -> str:
        if is_real_ch and is_v2:
            not_bot_expr = (
                "NOT multiSearchAnyCaseInsensitive(ua, "
                "['bot', 'crawler', 'spider', 'slurp', 'archiver', 'scraper', 'externalagent', 'extended', 'headless'])"
            )
            ua_extract_expr = "extract(lower(ua), '([a-z0-9]+)-(?:user|externalfetcher)')"
            ref_extract_expr = "extract(lower(referer), 'https?://(?:www\\\\.)?([^/.:;\\\\s]+)')"
            inner_sql = f"""
            SELECT
                ua,
                rb,
                ip,
                _w,
                if(ua_stem != '', ua_stem, if(is_ref_cand AND has_ref, {ref_extract_expr}, '')) AS ref_stem
            FROM (
                SELECT
                    ua,
                    rb,
                    ip,
                    _w,
                    referer,
                    has_ref,
                    is_ref_cand,
                    if(is_ref_cand AND has_ref_ua, {ua_extract_expr}, '') AS ua_stem
                FROM (
                    SELECT
                        ua,
                        rb,
                        ip,
                        _w,
                        referer,
                        has_ref,
                        has_ref_ua,
                        if(has_ip AND (has_ref OR has_ref_ua), if(ua = '', toUInt8(1), toUInt8({not_bot_expr})), toUInt8(0)) AS is_ref_cand
                    FROM (
                        SELECT
                            custom_fields['ua'] AS ua,
                            {rb_expr} AS rb,
                            {ip_sel},
                            {_request_weight_expr(scope.table)} AS _w,
                            custom_fields['referer'] AS referer,
                            {ip_non_empty} AS has_ip,
                            (custom_fields['referer'] != '' AND custom_fields['referer'] != '-') AS has_ref,
                            (positionCaseInsensitive(custom_fields['ua'], '-user') > 0
                             OR positionCaseInsensitive(custom_fields['ua'], '-externalfetcher') > 0) AS has_ref_ua
                        FROM {scope.table} {where_kw} __WHERE__{sample_clause}
                    )
                )
            )"""
        elif is_real_ch:
            not_bot_expr = (
                "NOT multiSearchAnyCaseInsensitive(ua, "
                "['bot', 'crawler', 'spider', 'slurp', 'archiver', 'scraper', 'externalagent', 'extended', 'headless'])"
            )
            ua_extract_expr = "extract(lower(ua), '([a-z0-9]+)-(?:user|externalfetcher)')"
            ref_extract_expr = "extract(lower(referer), 'https?://(?:www\\\\.)?([^/.:;\\\\s]+)')"
            inner_sql = f"""
            SELECT
                ua,
                rb,
                ip,
                _w,
                if(has_ip AND (ua = '' OR is_not_bot), if(ua_stem != '', ua_stem, ref_stem_raw), '') AS ref_stem
            FROM (
                SELECT
                    ua,
                    rb,
                    ip,
                    _w,
                    has_ip,
                    {not_bot_expr} AS is_not_bot,
                    {ua_extract_expr} AS ua_stem,
                    {ref_extract_expr} AS ref_stem_raw
                FROM (
                    SELECT
                        custom_fields['ua'] AS ua,
                        {rb_expr} AS rb,
                        {ip_sel},
                        {_request_weight_expr(scope.table)} AS _w,
                        custom_fields['referer'] AS referer,
                        {ip_non_empty} AS has_ip
                    FROM {scope.table} {where_kw} __WHERE__{sample_clause}
                )
            )"""
        else:
            has_ref_ua_expr = (
                "toUInt8(positionCaseInsensitive(ua, '-user') > 0 "
                "OR positionCaseInsensitive(ua, '-externalfetcher') > 0)"
            )
            not_bot_expr = (
                "NOT match(lower(ua), '(bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|headless)')"
            )
            ua_extract_expr = "extract(lower(ua), '([a-z0-9]+)-(?:user|externalfetcher)')"
            ref_extract_expr = "extract(lower(referer), 'https?://(?:www\\\\.)?([^/.:;\\\\s]+)')"
            inner_sql = f"""
            SELECT
                ua,
                rb,
                ip,
                _w,
                if(ua_stem != '', ua_stem, if(is_ref_cand AND has_ref, {ref_extract_expr}, '')) AS ref_stem
            FROM (
                SELECT
                    ua,
                    rb,
                    ip,
                    _w,
                    referer,
                    has_ref,
                    is_ref_cand,
                    if(is_ref_cand AND has_ref_ua, {ua_extract_expr}, '') AS ua_stem
                FROM (
                    SELECT
                        ua,
                        rb,
                        ip,
                        _w,
                        referer,
                        has_ref,
                        has_ref_ua,
                        if(has_ip AND (has_ref OR has_ref_ua), if(ua != '', {not_bot_expr}, toUInt8(1)), toUInt8(0)) AS is_ref_cand
                    FROM (
                        SELECT
                            ua,
                            rb,
                            ip,
                            _w,
                            referer,
                            has_ip,
                            has_ref,
                            if(has_ip AND ua != '', {has_ref_ua_expr}, toUInt8(0)) AS has_ref_ua
                        FROM (
                            SELECT
                                custom_fields['ua'] AS ua,
                                {rb_expr} AS rb,
                                {ip_sel},
                                {_request_weight_expr(scope.table)} AS _w,
                                custom_fields['referer'] AS referer,
                                {ip_non_empty} AS has_ip,
                                (custom_fields['referer'] != '' AND custom_fields['referer'] != '-') AS has_ref
                            FROM {scope.table} {where_kw} __WHERE__{sample_clause}
                        )
                    )
                )
            )"""
        return f"""
    SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes
    FROM (
        SELECT
            if(g_ua = 0, 'ua', 'ref') AS kind,
            if(g_ua = 0, ua, ref_stem) AS key,
            if(g_ua = 0, raw_cnt, ref_ips) AS cnt,
            if(g_ua = 0, raw_resp_bytes, 0.0) AS resp_bytes,
            if(g_ua = 0, sumIf(raw_cnt, g_ua = 0) OVER (), 0.0) AS site_cnt,
            if(g_ua = 0, ifNull(sumIf(raw_resp_bytes, g_ua = 0) OVER (), 0.0), 0.0) AS site_resp_bytes,
            row_number() OVER (PARTITION BY g_ua = 0, if(g_ua = 0, ua, ref_stem) != '' ORDER BY raw_resp_bytes DESC, raw_cnt DESC) AS rn
        FROM (
            SELECT
                grouping(ua) AS g_ua,
                grouping(ref_stem) AS g_ref,
                ua,
                ref_stem,
                sum(_w) AS raw_cnt,
                ifNull(sum(rb * _w), 0.0) AS raw_resp_bytes,
                toFloat64({uniq_fn}If(ip, ref_stem != '')) AS ref_ips
            FROM ({inner_sql}
            )
            GROUP BY GROUPING SETS ((ua), (ref_stem))
            HAVING g_ua = 0 OR (g_ref = 0 AND ref_stem != '')
        )
    )
    WHERE kind = 'ref' OR (key != '' AND rn <= 2000)
    """

    rows = _run(service, scope, "bot_efficiency", _build_bot_eff_sql(pk_sample))
    eff_stride = stride if pk_sample else 1
    if pk_sample and not rows:
        eff_stride = 1
        rows = _run(service, scope, "bot_efficiency", _build_bot_eff_sql(""))
    tagged: list[tuple[str, str, int, int]] = []
    if not any(str(r.get("kind") or "") == "site" for r in rows):
        for r in rows:
            if str(r.get("kind") or "") == "ua" and ("site_cnt" in r or "site_resp_bytes" in r):
                tagged.append(
                    (
                        "site",
                        "",
                        int(round(float(r.get("site_cnt") or 0.0) * eff_stride)),
                        int(round(float(r.get("site_resp_bytes") or 0.0) * eff_stride)),
                    )
                )
                break
    tagged.extend(
        (
            str(r["kind"] or ""),
            str(r["key"] or ""),
            int(round(float(r["cnt"] or 0.0) * eff_stride)),
            int(round(float(r["resp_bytes"] or 0.0) * eff_stride)),
        )
        for r in rows
    )
    return summarize_bot_efficiency_rows(tagged)


def _unpack_summap(val: Any) -> list[tuple[Any, float]]:
    if isinstance(val, Mapping):
        return [(k, float(v)) for k, v in val.items()]
    if isinstance(val, (list, tuple)) and len(val) == 2 and isinstance(val[0], (list, tuple)):
        return [(k, float(v)) for k, v in zip(val[0], val[1], strict=False)]
    return []


_AGG_ROLLUP_KEYS = (
    "fingerprint_coverage",
    "ipv6_adoption",
    "proxy_dist",
)
_OVERVIEW_FACT_KEYS = (
    "req_size_dist",
    "conn_reuse_dist",
)
_COMBINED_OVERVIEW_KEYS = (
    "fingerprint_coverage",
    "req_size_dist",
    "ipv6_adoption",
    "proxy_dist",
    "conn_reuse_dist",
)


def _security_sample_stride(span_seconds: float) -> int:
    if span_seconds >= 1_728_000:
        return 200
    if span_seconds >= 1_209_600:
        return 100
    if span_seconds >= 604_800:
        return 40
    if span_seconds >= 259_200:
        return 10
    if span_seconds >= 86_400:
        return 4
    return 1


def _hs_window_exceeds_exact_budget(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    max_rows: int = 2_000_000,
) -> bool:
    if start is None or end is None:
        return False
    agg_table = request_aggregates_read_table()
    fact_table = request_facts_read_table()
    memo_key = service_digest_key(
        service_id,
        {
            "ep": "hs_security_window_budget",
            "cid": client_cache_token(client),
            "s": normalize_cache_bound(start),
            "e": normalize_cache_bound(end),
            "max_rows": int(max_rows),
            "t": agg_table,
            "rt": fact_table,
        },
    )
    if (cached := _security_memo.cache.get(memo_key)) is not None:
        return bool(cached)
    try:
        from backend.high_scale.value_rollup import split_minute_window

        agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        int_start, int_end, edges = split_minute_window(start, end)
        q_params: dict[str, Any] = {"service_id": service_id, "start": start, "end": end}
        if not edges:
            sql = (
                "/* hs_security:window_budget */ "
                "SELECT toUInt64(sum(request_count)) AS total_requests "
                f"FROM {agg_table} "
                "WHERE service_id = {service_id:String} "
                "AND dimension = 'cache' "
                "AND bucket_start >= {start:DateTime64(3)} "
                "AND bucket_start < {end:DateTime64(3)} "
                f"AND {agg_fence}"
            )
        elif int_start < int_end:
            q_params["int_start"] = int_start
            q_params["int_end"] = int_end
            fact_fence = visible_publication_fence_sql(
                "request", client=client, service_id=service_id, table=fact_table
            )
            raw_edge_clause = _edge_ts_clause(edges, q_params)
            sql = (
                "/* hs_security:window_budget */ "
                "SELECT toUInt64(sum(request_count)) AS total_requests FROM ("
                f"SELECT toUInt64(sum(request_count)) AS request_count FROM {agg_table} "
                "WHERE service_id = {service_id:String} AND dimension = 'cache' "
                "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
                f"AND {agg_fence} "
                f"UNION ALL SELECT toUInt64(count()) AS request_count FROM {fact_table} "
                f"WHERE service_id = {{service_id:String}} AND {fact_fence} AND {raw_edge_clause})"
            )
        else:
            fact_fence = visible_publication_fence_sql(
                "request", client=client, service_id=service_id, table=fact_table
            )
            sql = (
                "/* hs_security:window_budget */ "
                f"SELECT toUInt64(count()) AS total_requests FROM {fact_table} "
                "WHERE service_id = {service_id:String} "
                "AND event_timestamp >= {start:DateTime64(3)} "
                "AND event_timestamp < {end:DateTime64(3)} "
                f"AND {fact_fence}"
            )
        rows = client.execute(sql, q_params)
        total = int((rows[0].get("total_requests") if rows else 0) or 0)
        exceeded = total > max_rows
        _security_memo.cache[memo_key] = exceeded
        return exceeded
    except Exception:
        return False


def _security_pk_sample_clause(scope: _Scope, stride: int) -> str:
    if stride <= 1 or scope.start is None or scope.end is None:
        return ""
    start_ts = int(scope.start.timestamp())
    end_ts = int(scope.end.timestamp())
    span_s = end_ts - start_ts
    if span_s <= 0:
        return ""
    target_sampled_s = max(1, span_s // stride)
    if span_s >= 120 and target_sampled_s >= 4:
        # Spread samples across the window so a quiet leading edge does not trigger full-scan fallbacks.
        n_windows = min(16, max(2, min(span_s // 60, target_sampled_s // 4)))
        base_w, rem_w = divmod(target_sampled_s, n_windows)
        step_s = span_s // n_windows
        windows: list[tuple[int, int]] = []
        for i in range(n_windows):
            slot_lo = start_ts + i * step_s
            slot_hi = end_ts if i == n_windows - 1 else start_ts + (i + 1) * step_s
            slot_dur = slot_hi - slot_lo
            w_dur = min(base_w + (1 if i < rem_w else 0), slot_dur)
            if w_dur <= 0:
                continue
            slack = slot_dur - w_dur
            offset = ((i * 13) % 24) * slack // 24 if slack > 0 else 0
            windows.append((slot_lo + offset, slot_lo + offset + w_dur))
    else:
        from backend.high_scale.insights.sql_queries import _pk_range_windows

        windows = _pk_range_windows(start_ts, end_ts, stride)
    if not windows:
        return f" AND line_ordinal % {stride} = 0"
    return f" AND {pk_range_or_expr(windows)}"


def _populate_sec_memo_bundle(sec_base_key: str | None, bundle: dict[str, Any]) -> None:
    if sec_base_key is None:
        return
    from backend.core.request_telemetry.tracker import current_clickhouse_scope
    from backend.utils.telemetry import get_queries

    sec_id = current_clickhouse_scope().get("section_id")
    sec_queries = [
        {**q, "is_cached": True}
        for q in get_queries()
        if isinstance(q, dict) and (sec_id is None or q.get("clickhouse", {}).get("section_id") == sec_id)
    ]
    for k, val in bundle.items():
        s_key = f"{sec_base_key}:{k}"
        _security_memo.cache[s_key] = val
        if sec_queries:
            _security_memo._telemetry_cache[s_key] = sec_queries


def _sec_combined_ngwaf(
    service: HighScaleService,
    scope: _Scope,
    bucket_seconds: int,
    sec_base_key: str | None,
    *,
    allow_unenriched_fallback: bool = True,
) -> dict[str, Any]:
    from backend.high_scale.value_rollup import split_minute_window

    w = _request_weight_expr(scope.table)
    is_v2 = _is_v2_table(scope.table)
    bot_col = "`_cf_ngwaf_bot`" if is_v2 else "custom_fields['ngwaf_bot']"
    wk_col = "`_cf_ngwaf_wellknown_bot`" if is_v2 else "custom_fields['ngwaf_wellknown_bot']"
    cat_col = "`_cf_ngwaf_bot_category`" if is_v2 else "custom_fields['ngwaf_bot_category']"
    extra_params: dict[str, Any] = {}
    if scope.filtered:
        sql = (
            f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
            f"{bot_col} AS bot_name, "
            f"anyIf({wk_col}, {wk_col} != '') AS wk_name, "
            f"anyIf({cat_col}, {cat_col} != '') AS bot_cat, "
            f"sum({w}) AS count "
            f"FROM {scope.table} WHERE __WHERE__ AND {bot_col} != '' "
            "GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
        )
    else:
        int_start, int_end, edges = split_minute_window(scope.start, scope.end)
        if not edges:
            sql = (
                f"SELECT intDiv(toUnixTimestamp(bucket_start), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                "value AS bot_name, "
                "anyIf(wellknown_bot_name, wellknown_bot_name != '') AS wk_name, "
                "anyIf(bot_category, bot_category != '') AS bot_cat, "
                f"sum({_SEC_DIM_WEIGHT}) AS count "
                f"FROM security_minute_dimensions WHERE {_NGWAF_PROJECTION_WHERE} "
                "GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
        elif int_start >= int_end:
            sql = (
                f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"{bot_col} AS bot_name, "
                f"anyIf({wk_col}, {wk_col} != '') AS wk_name, "
                f"anyIf({cat_col}, {cat_col} != '') AS bot_cat, "
                f"sum({w}) AS count "
                f"FROM {scope.table} WHERE __WHERE__ AND {bot_col} != '' "
                "GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
        else:
            extra_params["int_start"] = int_start
            extra_params["int_end"] = int_end
            edge_clause = _edge_ts_clause(edges, extra_params)
            fact_fence = visible_publication_fence_sql(
                "request", client=service.client, service_id=service.service_id, table=scope.table
            )
            sql = (
                "SELECT bucket_ts, bot_name, anyIf(wk_name, wk_name != '') AS wk_name, "
                "anyIf(bot_cat, bot_cat != '') AS bot_cat, sum(req_cnt) AS count FROM ("
                f"SELECT intDiv(toUnixTimestamp(bucket_start), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                "value AS bot_name, wellknown_bot_name AS wk_name, bot_category AS bot_cat, "
                f"toFloat64({_SEC_DIM_WEIGHT}) AS req_cnt FROM security_minute_dimensions "
                f"WHERE service_id={{service_id:String}} AND {visible_publication_fence_sql('security_dimensions')} "
                "AND dimension='ngwaf_bot' AND bucket_start >= {int_start:DateTime64(3)} "
                "AND bucket_start < {int_end:DateTime64(3)} "
                "UNION ALL "
                f"SELECT intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds} AS bucket_ts, "
                f"{bot_col} AS bot_name, {wk_col} AS wk_name, "
                f"{cat_col} AS bot_cat, {w} AS req_cnt FROM {scope.table} "
                f"WHERE service_id={{service_id:String}} AND {fact_fence} AND {edge_clause} "
                f"AND {bot_col} != ''"
                ") GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name"
            )
    rows = _run(service, scope, "ngwaf_combined", sql, **extra_params)
    ts_counts: dict[tuple[str, str], float] = defaultdict(float)
    bot_totals: dict[str, float] = defaultdict(float)
    bot_wk: dict[str, str] = {}
    bot_cat: dict[str, str] = {}
    for r in rows:
        bot_name = r["bot_name"]
        cnt = float(r["count"] or 0.0)
        ts_iso = _sec_iso(r["bucket_ts"])
        if ts_iso:
            ts_counts[(ts_iso, str(bot_name))] += cnt
        bot_totals[bot_name] += cnt
        wk = str(r.get("wk_name") or "")
        if wk and bot_name not in bot_wk:
            bot_wk[bot_name] = wk
        cat = str(r.get("bot_cat") or "")
        if cat and bot_name not in bot_cat:
            bot_cat[bot_name] = cat
    if allow_unenriched_fallback and not rows and is_real_clickhouse_client(service.client):
        fb_totals, fb_wk, fb_cat, fb_ts = _resolve_unenriched_ngwaf_bots(service, scope, bucket_seconds)
        for bname, cnt in fb_totals.items():
            bot_totals[bname] += cnt
            if bname not in bot_wk and fb_wk.get(bname):
                bot_wk[bname] = fb_wk[bname]
            if bname not in bot_cat and fb_cat.get(bname):
                bot_cat[bname] = fb_cat[bname]
        for r in fb_ts:
            ts_counts[(r["time"], str(r["bot_name"]))] += float(r["count"])
    ts_rows = [{"time": t, "bot_name": b, "count": int(round(c))} for (t, b), c in sorted(ts_counts.items())]
    bots_rows = [
        shape_security_ngwaf_bot_row(name, bot_wk.get(name, ""), bot_cat.get(name, ""), int(round(total)))
        for name, total in sorted(bot_totals.items(), key=lambda kv: kv[1], reverse=True)
    ]
    bundle = {
        "ngwaf_verified_bots": bots_rows,
        "ngwaf_verified_bots_ts": ts_rows,
    }
    _populate_sec_memo_bundle(sec_base_key, bundle)
    return bundle


def _flat_bucket_countifs(
    col: str,
    buckets: tuple[tuple[int, str], ...],
    last: str,
    prefix: str,
    *,
    min_exclusive: int | None = None,
    weight_expr: str | None = None,
) -> tuple[str, tuple[tuple[str, str], ...]]:
    exprs: list[str] = []
    aliases: list[tuple[str, str]] = []
    prev: int | None = min_exclusive
    for idx, (upper, label) in enumerate(buckets):
        alias = f"{prefix}_{idx}"
        cond = f"{col} > {prev} AND {col} <= {upper}" if prev is not None else f"{col} <= {upper}"
        exprs.append(f"sumIf({weight_expr}, {cond}) AS {alias}" if weight_expr else f"countIf({cond}) AS {alias}")
        aliases.append((alias, label))
        prev = upper
    last_alias = f"{prefix}_{len(buckets)}"
    exprs.append(
        f"sumIf({weight_expr}, {col} > {prev}) AS {last_alias}"
        if weight_expr
        else f"countIf({col} > {prev}) AS {last_alias}"
    )
    aliases.append((last_alias, last))
    return ", ".join(exprs), tuple(aliases)


def _sec_combined_overview(
    service: HighScaleService,
    scope: _Scope,
    sec_base_key: str | None,
    *,
    bucket_seconds: int = 3600,
    include_agg_metrics: bool = True,
    include_verified_bots: bool = False,
    include_unenriched_vb: bool = True,
    stride: int = 1,
) -> dict[str, Any]:
    h_countifs, h_aliases = _flat_bucket_countifs("h", _REQ_HEADER_BUCKETS, _REQ_HEADER_LAST, "h_b", weight_expr="_w")
    c_countifs, c_aliases = _flat_bucket_countifs(
        "c", _CONN_REUSE_BUCKETS, _CONN_REUSE_LAST, "c_b", min_exclusive=0, weight_expr="_w"
    )
    bucket_expr = (
        f"intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds}"
        if include_verified_bots
        else "toUnixTimestamp(toStartOfHour(event_timestamp))"
    )
    agg_select = (
        "sum(_w) AS total_rows, "
        "sumIf(_w, has_tls) AS tls_populated, "
        "sumIf(_w, is_v6) AS ipv6_rows, "
        "sumIf(_w, has_ip_version) AS ipv6_observed, "
        if include_agg_metrics
        else ""
    )
    agg_map_select = (
        ", sumMap(if(p_t != '', [p_t], []), if(p_t != '', [_w], [])) AS p_map" if include_agg_metrics else ""
    )
    agg_inner = (
        f"custom_fields['tls_ciphers_sha'] != '' AS has_tls, {_is_ipv6_expr(scope.table)} AS is_v6, "
        f"{_ipv6_observed_expr(scope.table)} AS has_ip_version, custom_fields['p_type'] AS p_t, "
        if include_agg_metrics
        else ""
    )
    is_v2 = _is_v2_table(scope.table)
    waf_sig_col = "`_cf_waf_sig`" if is_v2 else "custom_fields['waf_sig']"
    ngwaf_bot_col = "`_cf_ngwaf_bot`" if is_v2 else "custom_fields['ngwaf_bot']"
    vb_select = ", sumMap(vb_tags, arrayMap(_ -> _w, vb_tags)) AS vb_map" if include_verified_bots else ""
    vb_inner = (
        f", if(positionCaseInsensitive({waf_sig_col}, 'VERIFIED-BOT.') > 0, "
        "arrayMap(t -> substring(t, length('VERIFIED-BOT.') + 1), "
        "arrayFilter(t -> startsWith(lower(t), 'verified-bot.') AND length(t) > length('VERIFIED-BOT.'), "
        f"arrayMap(x -> trim(x), splitByChar(',', {waf_sig_col})))), "
        "CAST([], 'Array(String)')) AS vb_tags"
        if include_verified_bots
        else ""
    )
    unenriched_select = (
        "countIf(has_unenriched_vb) AS unenriched_vb, " if include_unenriched_vb else "toUInt64(0) AS unenriched_vb, "
    )
    unenriched_inner = (
        f"{ngwaf_bot_col} = '' AND position({waf_sig_col}, 'VERIFIED-BOT') > 0 AS has_unenriched_vb, "
        if include_unenriched_vb
        else ""
    )
    sample_clause = _security_pk_sample_clause(scope, stride)
    overview_sql = (
        f"SELECT {bucket_expr} AS bucket_ts, "
        f"{agg_select}"
        f"{unenriched_select}"
        f"{h_countifs}, "
        f"{c_countifs}"
        f"{agg_map_select}{vb_select} "
        f"FROM (SELECT event_timestamp, {_request_weight_expr(scope.table)} AS _w, "
        f"{agg_inner}"
        f"{unenriched_inner}"
        f"{_req_header_bytes_expr(scope.table)} AS h, "
        f"{_conn_requests_expr(scope.table)} AS c{vb_inner} "
        f"FROM {scope.table} PREWHERE __WHERE__{sample_clause}) GROUP BY bucket_ts ORDER BY bucket_ts"
    )
    rows = _run(service, scope, "overview_5in1", overview_sql)
    total_rows = 0.0
    tls_pop = 0.0
    unenriched_vb = 0
    ipv6_by_hour: dict[int, list[float]] = {}
    h_counts: dict[str, float] = defaultdict(float)
    c_counts: dict[str, float] = defaultdict(float)
    p_counts: dict[str, float] = defaultdict(float)
    vb_entries: list[tuple[int, str, int]] = []
    for r in rows:
        b_ts = int(r["bucket_ts"])
        if include_agg_metrics:
            total_rows += float(r.get("total_rows") or 0.0) * stride
            tls_pop += float(r.get("tls_populated") or 0.0) * stride
            observed = float(r.get("ipv6_observed") or 0.0)
            if observed > 0:
                hr_ts = (b_ts // 3600) * 3600
                acc = ipv6_by_hour.setdefault(hr_ts, [0.0, 0.0])
                acc[0] += float(r.get("ipv6_rows") or 0.0)
                acc[1] += observed
            for k, v in _unpack_summap(r.get("p_map")):
                if k:
                    p_counts[_normalize_proxy_type(k)] += v * stride
        unenriched_vb += int(r.get("unenriched_vb") or 0)
        for alias, label in h_aliases:
            if cnt := float(r.get(alias) or 0.0):
                h_counts[label] += cnt * stride
        for alias, label in c_aliases:
            if cnt := float(r.get(alias) or 0.0):
                c_counts[label] += cnt * stride
        if include_verified_bots:
            for k, v in _unpack_summap(r.get("vb_map")):
                if k and v > 0:
                    vb_entries.append((b_ts, str(k), int(round(v * stride))))
    h_order = [*(lbl for _, lbl in _REQ_HEADER_BUCKETS), _REQ_HEADER_LAST]
    c_order = [*(lbl for _, lbl in _CONN_REUSE_BUCKETS), _CONN_REUSE_LAST]
    bundle: dict[str, Any] = {
        "req_size_dist": [{"bucket": b, "count": int(round(h_counts[b]))} for b in h_order if h_counts.get(b, 0) > 0],
        "conn_reuse_dist": [{"bucket": b, "count": int(round(c_counts[b]))} for b in c_order if c_counts.get(b, 0) > 0],
    }
    if include_agg_metrics:
        bundle["fingerprint_coverage"] = {"tls_ciphers_sha": (tls_pop / total_rows) if total_rows > 0 else 0.0}
        bundle["ipv6_adoption"] = [
            {"time": _sec_iso(hr_ts), "pct": ipv6_cnt * 100.0 / tot_cnt}
            for hr_ts, (ipv6_cnt, tot_cnt) in sorted(ipv6_by_hour.items())
        ]
        bundle["proxy_dist"] = [
            {"type": k, "count": int(round(v))}
            for k, v in sorted(p_counts.items(), key=lambda kv: kv[1], reverse=True)
            if v > 0
        ]
    if include_verified_bots:
        bundle["verified_bots_ts"] = [
            {"time": _sec_iso(ts), "bot_type": bt, "count": cnt}
            for ts, bt, cnt in sorted(vb_entries, key=lambda item: (item[0], item[1]))
        ]
    _populate_sec_memo_bundle(sec_base_key, bundle)
    bundle["_unenriched_vb"] = unenriched_vb
    return bundle


def _sec_combined_tls_ips(
    service: HighScaleService,
    scope: _Scope,
    mask_ips: bool,
    sec_base_key: str | None,
    *,
    stride: int = 1,
    breakdown_sections: tuple[str, ...] | None = None,
    include_ciphers: bool | None = None,
    fold_overview: bool = False,
    include_unenriched_vb: bool = False,
) -> dict[str, Any]:
    pk_sample = _security_pk_sample_clause(scope, stride)
    sections_to_query: tuple[str, ...]
    if breakdown_sections is None:
        sections_to_query = ("tls_fingerprints", "tls_ciphers") if include_ciphers else ("tls_fingerprints",)
    else:
        sections_to_query = breakdown_sections
    specs = [SECURITY_BREAKDOWN_SPECS[name] for name in sections_to_query if name in SECURITY_BREAKDOWN_SPECS]
    if not specs:
        specs = [SECURITY_BREAKDOWN_SPECS["tls_fingerprints"]]
    include_v3_col = any(spec.include_share_pct for spec in specs)
    if fold_overview and all(_VIRTUAL_CSV_COLUMNS.get(spec.cf_key) is None for spec in specs):
        h_countifs, h_aliases = _flat_bucket_countifs(
            "_h", _REQ_HEADER_BUCKETS, _REQ_HEADER_LAST, "h_b", weight_expr="_w"
        )
        c_countifs, c_aliases = _flat_bucket_countifs(
            "_c", _CONN_REUSE_BUCKETS, _CONN_REUSE_LAST, "c_b", min_exclusive=0, weight_expr="_w"
        )
        is_v2 = _is_v2_table(scope.table)
        ngwaf_bot_col = "`_cf_ngwaf_bot`" if is_v2 else "custom_fields['ngwaf_bot']"
        waf_sig_col = "`_cf_waf_sig`" if is_v2 else "custom_fields['waf_sig']"
        unenriched_inner = (
            f", {ngwaf_bot_col} = '' AND position({waf_sig_col}, 'VERIFIED-BOT') > 0 AS _has_unenriched_vb"
            if include_unenriched_vb
            else ""
        )
        unenriched_select = (
            "countIf(_has_unenriched_vb) AS unenriched_vb" if include_unenriched_vb else "toUInt64(0) AS unenriched_vb"
        )
        dim_inner = ", ".join(
            f"{_breakdown_sql_col(spec, table=scope.table)} AS _d_{i}" for i, spec in enumerate(specs)
        )
        dim_pass = ", ".join(f"_d_{i}" for i in range(len(specs)))
        g_dim_selects = ", ".join(f"grouping(_d_{i}) AS g_d_{i}" for i in range(len(specs)))
        all_g_d_one = " AND ".join(f"g_d_{i} = 1" for i in range(len(specs)))
        share_tags = [f"'{spec.kind_tag}'" for spec in specs if spec.include_share_pct]
        asc_tags = [f"'{spec.kind_tag}'" for spec in specs if spec.tie_break_asc]
        v3_window = (
            f"if(kind IN ({', '.join(share_tags)}), toFloat64(sum(v2) OVER (PARTITION BY kind)), 0.0) AS v3, "
            if share_tags
            else ""
        )
        v3_outer = ", v3" if share_tags else ""
        order_tie = f", if(kind IN ({', '.join(asc_tags)}), k, '') ASC" if asc_tags else ""
        ov_cols = ", ".join([*(a for a, _ in h_aliases), *(a for a, _ in c_aliases), "unenriched_vb"])
        if is_v2:
            # Keep client_ip typed inside GROUPING SETS and format IPv6 strings only on the top-10 rows.
            g_sets = ", ".join([*(f"(_d_{i})" for i in range(len(specs))), "(_ip_k)", "()"])
            kind_arms = ", ".join(
                [*(f"g_d_{i} = 0, '{spec.kind_tag}'" for i, spec in enumerate(specs)), "g_ip = 0, 'ip'"]
            )
            k_arms = ", ".join(f"g_d_{i} = 0, _d_{i}" for i in range(len(specs)))
            v1_arms = ", ".join(
                [
                    *(
                        f"g_d_{i} = 0, "
                        + (
                            f"toUInt64(ifNull(uniqCombined64If(_ip, _d_{i} != ''), 0)) + toUInt64(maxIf(1, _d_{i} != '' AND NOT _has_ip))"
                            if spec.include_uniq_ip
                            else "toUInt64(0)"
                        )
                        for i, spec in enumerate(specs)
                    ),
                    "g_ip = 0, toUInt64(ifNull(maxIf(_h, isNotNull(_ip_k)), 0))",
                ]
            )
            having_parts = [
                f"({all_g_d_one} AND g_ip = 1)",
                "(g_ip = 0 AND isNotNull(_ip_k))",
                *(f"(g_d_{i} = 0 AND _d_{i} != '')" for i in range(len(specs))),
            ]
            limit_where = " OR ".join(
                [
                    "kind = 'ov'",
                    "(kind = 'ip' AND rn <= 10)",
                    *(f"(kind = '{spec.kind_tag}' AND rn <= {spec.limit})" for spec in specs),
                ]
            )
            sql = (
                f"SELECT kind, if(kind = 'ip', {_format_v2_client_ip_sql('_ip_k')}, k) AS k, "
                f"v1, v2{v3_outer}, {ov_cols} FROM ("
                f"SELECT kind, k, _ip_k, v1, v2, {v3_window}"
                f"row_number() OVER (PARTITION BY kind ORDER BY if(kind = 'ip', toFloat64(v1), toFloat64(v2)) DESC{order_tie}) AS rn, "
                f"{ov_cols} FROM ("
                f"SELECT {g_dim_selects}, grouping(_ip_k) AS g_ip, _ip_k, "
                f"multiIf({kind_arms}, 'ov') AS kind, "
                f"multiIf({k_arms}, '') AS k, "
                f"multiIf({v1_arms}, toUInt64(0)) AS v1, "
                f"if(g_ip = 0 OR ({all_g_d_one}), 0.0, sum(_w)) AS v2, "
                f"{h_countifs}, {c_countifs}, {unenriched_select} "
                "FROM ("
                f"SELECT _ip, _has_ip, _h, _c, _w, "
                f"if(_has_ip AND isNotNull(_h), _ip, CAST(NULL, 'Nullable(IPv6)')) AS _ip_k, {dim_pass}"
                f"{', _has_unenriched_vb' if include_unenriched_vb else ''} FROM ("
                f"SELECT client_ip AS _ip, isNotNull(client_ip) AS _has_ip, "
                f"{_req_header_bytes_expr(scope.table)} AS _h, "
                f"{_conn_requests_expr(scope.table)} AS _c, "
                f"{_request_weight_expr(scope.table)} AS _w, "
                f"{dim_inner}{unenriched_inner} "
                f"FROM {scope.table} PREWHERE __WHERE__{pk_sample})) "
                f"GROUP BY GROUPING SETS ({g_sets}) "
                f"HAVING {' OR '.join(having_parts)})) "
                f"WHERE {limit_where}"
            )
        else:
            ip_expr = "client_ip"
            ip_non_empty = "client_ip != ''"
            g_sets = ", ".join([*(f"(_d_{i})" for i in range(len(specs))), "(_ip_k)", "()"])
            kind_arms = ", ".join(
                [*(f"g_d_{i} = 0, '{spec.kind_tag}'" for i, spec in enumerate(specs)), "g_ip = 0, 'ip'"]
            )
            k_arms = ", ".join([*(f"g_d_{i} = 0, _d_{i}" for i in range(len(specs))), "g_ip = 0, _ip_k"])
            v1_arms = ", ".join(
                [
                    *(
                        f"g_d_{i} = 0, "
                        + (f"toUInt64(uniqCombined64If(_ip, _d_{i} != ''))" if spec.include_uniq_ip else "toUInt64(0)")
                        for i, spec in enumerate(specs)
                    ),
                    "g_ip = 0, toUInt64(ifNull(maxIf(_h, _ip_k != ''), 0))",
                ]
            )
            having_parts = [
                f"({all_g_d_one} AND g_ip = 1)",
                "(g_ip = 0 AND _ip_k != '')",
                *(f"(g_d_{i} = 0 AND _d_{i} != '')" for i in range(len(specs))),
            ]
            limit_where = " OR ".join(
                [
                    "kind = 'ov'",
                    "(kind = 'ip' AND rn <= 10)",
                    *(f"(kind = '{spec.kind_tag}' AND rn <= {spec.limit})" for spec in specs),
                ]
            )
            sql = (
                f"SELECT kind, k, v1, v2{v3_outer}, {ov_cols} FROM ("
                f"SELECT kind, k, v1, v2, {v3_window}"
                f"row_number() OVER (PARTITION BY kind ORDER BY if(kind = 'ip', toFloat64(v1), toFloat64(v2)) DESC{order_tie}) AS rn, "
                f"{ov_cols} FROM ("
                f"SELECT {g_dim_selects}, grouping(_ip_k) AS g_ip, "
                f"multiIf({kind_arms}, 'ov') AS kind, "
                f"multiIf({k_arms}, '') AS k, "
                f"multiIf({v1_arms}, toUInt64(0)) AS v1, "
                f"if(g_ip = 0 OR ({all_g_d_one}), 0.0, sum(_w)) AS v2, "
                f"{h_countifs}, {c_countifs}, {unenriched_select} "
                "FROM ("
                f"SELECT _ip, _h, _c, _w, if(_has_ip AND isNotNull(_h), _ip, '') AS _ip_k, {dim_pass}"
                f"{', _has_unenriched_vb' if include_unenriched_vb else ''} FROM ("
                f"SELECT {ip_expr} AS _ip, {ip_non_empty} AS _has_ip, "
                f"{_req_header_bytes_expr(scope.table)} AS _h, "
                f"{_conn_requests_expr(scope.table)} AS _c, "
                f"{_request_weight_expr(scope.table)} AS _w, "
                f"{dim_inner}{unenriched_inner} "
                f"FROM {scope.table} PREWHERE __WHERE__{pk_sample})) "
                f"GROUP BY GROUPING SETS ({g_sets}) "
                f"HAVING {' OR '.join(having_parts)})) "
                f"WHERE {limit_where}"
            )
        rows = _run(service, scope, "tls_and_ips", sql)
        ips = [
            shape_security_top_ip_header_row(r["k"], r["v1"], mask_ips=mask_ips)
            for r in rows
            if str(r.get("kind") or "") == "ip"
        ]
        ips.sort(key=lambda x: x["max_header"], reverse=True)
        h_counts: dict[str, float] = defaultdict(float)
        c_counts: dict[str, float] = defaultdict(float)
        unenriched_vb = 0
        for r in rows:
            if str(r.get("kind") or "") != "ov":
                continue
            unenriched_vb += int(r.get("unenriched_vb") or 0)
            for alias, label in h_aliases:
                if cnt := float(r.get(alias) or 0.0):
                    h_counts[label] += cnt * stride
            for alias, label in c_aliases:
                if cnt := float(r.get(alias) or 0.0):
                    c_counts[label] += cnt * stride
        h_order = [*(lbl for _, lbl in _REQ_HEADER_BUCKETS), _REQ_HEADER_LAST]
        c_order = [*(lbl for _, lbl in _CONN_REUSE_BUCKETS), _CONN_REUSE_LAST]
        folded_bundle: dict[str, Any] = {
            "top_ips_header": ips,
            "req_size_dist": [
                {"bucket": b, "count": int(round(h_counts[b]))} for b in h_order if h_counts.get(b, 0) > 0
            ],
            "conn_reuse_dist": [
                {"bucket": b, "count": int(round(c_counts[b]))} for b in c_order if c_counts.get(b, 0) > 0
            ],
        }
        rounded_rows = [
            {
                **r,
                "v2": int(round(float(r.get("v2") or 0.0))),
                **({"v3": int(round(float(r.get("v3") or 0.0)))} if "v3" in r else {}),
            }
            for r in rows
        ]
        for spec in specs:
            folded_bundle[spec.section] = shape_coalesced_breakdown_rows(spec, rounded_rows, stride=stride)
        _populate_sec_memo_bundle(sec_base_key, folded_bundle)
        folded_bundle["_unenriched_vb"] = unenriched_vb
        return folded_bundle
    parts = [
        _weight_breakdown_sql(
            build_coalesced_breakdown_branch(
                spec, pk_sample=pk_sample, include_v3_col=include_v3_col, table=scope.table
            ),
            scope.table,
            coalesced=True,
        )
        for spec in specs
    ]
    if _is_v2_table(scope.table):
        ip_sql = (
            f"SELECT kind, {_format_v2_client_ip_sql('_ip_k')} AS k, v1, v2{', v3' if include_v3_col else ''} FROM ("
            f"SELECT 'ip' AS kind, client_ip AS _ip_k, toUInt64(max(toUInt64(`_cf_req_header_bytes`))) AS v1, "
            f"toFloat64(0) AS v2{', toFloat64(0) AS v3' if include_v3_col else ''} "
            f"FROM {scope.table} PREWHERE __WHERE__{pk_sample} "
            "WHERE isNotNull(client_ip) AND isNotNull(`_cf_req_header_bytes`) "
            "GROUP BY _ip_k ORDER BY v1 DESC LIMIT 10)"
        )
    else:
        ip_sql = (
            f"SELECT kind, k, v1, v2{', v3' if include_v3_col else ''} FROM ("
            f"SELECT 'ip' AS kind, client_ip AS k, toUInt64(max(h)) AS v1, toFloat64(0) AS v2"
            f"{', toFloat64(0) AS v3' if include_v3_col else ''} FROM ("
            "SELECT client_ip, toUInt64OrNull(custom_fields['req_header_bytes']) AS h "
            f"FROM {scope.table} PREWHERE __WHERE__{pk_sample} AND client_ip != '' AND custom_fields['req_header_bytes'] != ''"
            ") WHERE h IS NOT NULL GROUP BY k ORDER BY v1 DESC LIMIT 10)"
        )
    parts.insert(1, ip_sql)
    sql = " UNION ALL ".join(parts)
    rows = _run(service, scope, "tls_and_ips", sql)
    ips = [
        shape_security_top_ip_header_row(r["k"], r["v1"], mask_ips=mask_ips)
        for r in rows
        if str(r.get("kind") or "") == "ip"
    ]
    ips.sort(key=lambda x: x["max_header"], reverse=True)
    bundle: dict[str, Any] = {
        "top_ips_header": ips,
    }
    rounded_rows = [
        {
            **r,
            "v2": int(round(float(r.get("v2") or 0.0))),
            **({"v3": int(round(float(r.get("v3") or 0.0)))} if "v3" in r else {}),
        }
        for r in rows
    ]
    for spec in specs:
        bundle[spec.section] = shape_coalesced_breakdown_rows(spec, rounded_rows, stride=stride)
    _populate_sec_memo_bundle(sec_base_key, bundle)
    return bundle


def _memo_key(service_id: str, payload: dict[str, Any], *, table: str) -> str:
    if table == REQUEST_FACTS_V2_TABLE:
        payload = {**payload, "rt": table}
    return service_digest_key(service_id, payload)


def security_aggregates(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    sections: set[str] | None = None,
    mask_ips: bool = False,
) -> SecurityAggregatesResponse:
    start_dt, end_dt = parse_time_window(start_time, end_time)
    bucket_seconds = clamp_bucket_seconds(_bucket_seconds(req), start_dt, end_dt, max_buckets=8640)
    read_table = request_facts_read_table()
    memo_key = _memo_key(
        service.service_id,
        {
            "ep": "hs_security_aggregates",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(start_time),
            "e": normalize_cache_bound(end_time),
            "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
            "b": int(bucket_seconds),
            "sec": sorted(sections) if sections is not None else None,
            "m": bool(mask_ips),
            "t": request_aggregates_read_table(),
        },
        table=read_table,
    )
    if (cached := _security_memo.get_with_telemetry(memo_key)) is not None:
        return SecurityAggregatesResponse.with_telemetry(**cached)

    def _compute() -> dict[str, Any]:
        if (cached_inner := _security_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        scope = _scope(service, req, start_time, end_time)
        is_real_ch = is_real_clickhouse_client(service.client)
        sec_base_key = (
            _memo_key(
                service.service_id,
                {
                    "ep": "hs_sec_sec_base",
                    "cid": client_cache_token(service.client),
                    "s": normalize_cache_bound(start_time),
                    "e": normalize_cache_bound(end_time),
                    "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
                    "b": int(bucket_seconds),
                    "m": bool(mask_ips),
                    "t": request_aggregates_read_table(),
                },
                table=scope.table,
            )
            if is_real_ch
            else None
        )

        def _wrap_sec(sec_name: str, fn: Callable[[], Any]) -> Callable[[], Any]:
            if sec_base_key is None or sec_name in ("_top_bots", "_proxies"):
                return fn
            s_key = f"{sec_base_key}:{sec_name}"

            def _wrapped() -> Any:
                from backend.core.request_telemetry.tracker import current_clickhouse_scope
                from backend.utils.telemetry import get_queries

                if (hit := _security_memo.cache.get(s_key)) is not None:
                    if cached_qs := _security_memo._telemetry_cache.get(s_key):
                        qs = get_queries()
                        existing_sqls = {q.get("sql") for q in qs if isinstance(q, dict)}
                        for cq in cached_qs:
                            if isinstance(cq, dict) and cq.get("sql") not in existing_sqls:
                                qs.append(cq.copy())
                                existing_sqls.add(cq.get("sql"))
                    return hit
                sec_id = current_clickhouse_scope().get("section_id")
                val = fn()
                _security_memo.cache[s_key] = val
                sec_queries = [
                    {**q, "is_cached": True}
                    for q in get_queries()
                    if isinstance(q, dict) and (sec_id is None or q.get("clickhouse", {}).get("section_id") == sec_id)
                ]
                if sec_queries:
                    _security_memo._telemetry_cache[s_key] = sec_queries
                return val

            return _wrapped

        def want(name: str) -> bool:
            return sections is None or name in sections

        agg_eligible = _agg_rollup_eligible(service, scope)
        vb_agg_eligible = _vb_agg_eligible(service, scope, bucket_seconds)
        hourly_eligible = False
        if agg_eligible:
            from backend.high_scale.aggregate_query import can_use_hourly_rollup

            hourly_eligible = can_use_hourly_rollup(service.client, "request", scope.start, scope.end) is not None
        agg_rollup_candidates = (
            (*_AGG_ROLLUP_KEYS, "verified_bots_ts")
            if (vb_agg_eligible and (not hourly_eligible or _vb_hourly_eligible(bucket_seconds)))
            else _AGG_ROLLUP_KEYS
        )
        wanted_agg_rollup = (
            tuple(
                k
                for k in agg_rollup_candidates
                if want(k) and (sec_base_key is None or f"{sec_base_key}:{k}" not in _security_memo.cache)
            )
            if agg_eligible
            else ()
        )
        use_combined_agg_rollup = len(wanted_agg_rollup) >= 2
        combined_agg_set = frozenset(wanted_agg_rollup) if use_combined_agg_rollup else frozenset()

        want_any_ngwaf = want("ngwaf_verified_bots") or want("ngwaf_verified_bots_ts")
        use_combined_ngwaf = (
            is_real_ch
            and want_any_ngwaf
            and (
                sec_base_key is None
                or (
                    f"{sec_base_key}:ngwaf_verified_bots" not in _security_memo.cache
                    and f"{sec_base_key}:ngwaf_verified_bots_ts" not in _security_memo.cache
                )
            )
        )
        include_unenriched_vb = use_combined_ngwaf and bool(_ngwaf_workspace_id(service))
        can_fold_vb = is_real_ch and bucket_seconds <= 3600 and 3600 % bucket_seconds == 0 and not vb_agg_eligible
        base_overview_keys = _OVERVIEW_FACT_KEYS if agg_eligible else _COMBINED_OVERVIEW_KEYS
        overview_keys = (*base_overview_keys, "verified_bots_ts") if can_fold_vb else base_overview_keys
        wanted_overview = [
            k
            for k in overview_keys
            if want(k) and (sec_base_key is None or f"{sec_base_key}:{k}" not in _security_memo.cache)
        ]
        use_combined_overview = is_real_ch and (
            len(wanted_overview) >= 2 or (include_unenriched_vb and len(wanted_overview) >= 1)
        )
        fold_vb_in_overview = use_combined_overview and can_fold_vb and ("verified_bots_ts" in wanted_overview)
        use_combined_tls_ips = (
            is_real_ch
            and want("tls_fingerprints")
            and want("top_ips_header")
            and (
                sec_base_key is None
                or (
                    f"{sec_base_key}:tls_fingerprints" not in _security_memo.cache
                    and f"{sec_base_key}:top_ips_header" not in _security_memo.cache
                )
            )
        )
        coalesced_breakdowns = (
            tuple(
                spec.section
                for spec in SECURITY_BREAKDOWN_SPECS.values()
                if spec.section == "tls_fingerprints"
                or (
                    use_combined_tls_ips
                    and want(spec.section)
                    and (sec_base_key is None or f"{sec_base_key}:{spec.section}" not in _security_memo.cache)
                )
            )
            if use_combined_tls_ips
            else ()
        )
        coalesced_breakdown_set = frozenset(coalesced_breakdowns)
        fold_overview_in_tls_ips = (
            use_combined_tls_ips
            and use_combined_overview
            and agg_eligible
            and not fold_vb_in_overview
            and all(_VIRTUAL_CSV_COLUMNS.get(SECURITY_BREAKDOWN_SPECS[s].cf_key) is None for s in coalesced_breakdowns)
        )
        need_budget = use_combined_tls_ips or use_combined_overview or want("bot_efficiency") or want("proxies")
        need_stride = (
            need_budget
            or want("wellknown_bots")
            or any(
                want(spec.section) and spec.section not in coalesced_breakdown_set
                for spec in SECURITY_BREAKDOWN_SPECS.values()
            )
        )
        trace = HighScaleSections(service.service_id, "security")
        res: dict[str, Any] = {}
        span_s = (
            (scope.end - scope.start).total_seconds() if (scope.start is not None and scope.end is not None) else 0.0
        )
        stride = (
            _security_sample_stride(span_s)
            if (
                need_stride
                and is_real_ch
                and span_s > 0
                and (span_s >= 259_200 or not os.getenv("PYTEST_CURRENT_TEST"))
            )
            else 1
        )
        can_prefetch_agg_rollup = (
            need_stride and is_real_ch and use_combined_agg_rollup and "fingerprint_coverage" in wanted_agg_rollup
        )
        est_rows: float | None = None
        if need_stride and is_real_ch:
            from backend.high_scale.network import (
                _cached_window_rows,
                _hs_estimated_window_rows,
                _network_row_count_stride,
                _window_rows_cache,
                _window_rows_cache_key,
            )

            est_rows = _cached_window_rows(service.client, service.service_id, scope.start, scope.end)
            if est_rows is None and span_s > 86400.0:
                est_rows = _hs_estimated_window_rows(
                    service.client, service.service_id, scope.start, scope.end, query_aggregates=False
                )
        defer_agg_rollup = can_prefetch_agg_rollup and span_s > 86400.0 and stride > 1
        prefetch_agg_rollup = can_prefetch_agg_rollup and est_rows is None and not defer_agg_rollup
        prefetched_total_rows: int | None = None
        if prefetch_agg_rollup:
            agg_bundle = trace.run(
                "_combined_agg_rollup",
                lambda: _sec_combined_agg_rollup(
                    service,
                    scope,
                    wanted_agg_rollup,
                    sec_base_key,
                    bucket_seconds=bucket_seconds,
                    include_total_rows=True,
                ),
                source="projection",
            )
            raw_total = agg_bundle.pop("_total_rows", None)
            if raw_total is not None:
                prefetched_total_rows = int(raw_total)
            res.update(agg_bundle)
        if need_stride and is_real_ch:
            if prefetched_total_rows is not None:
                est_rows = float(prefetched_total_rows)
                if (
                    key_info := _window_rows_cache_key(service.client, service.service_id, scope.start, scope.end)
                ) is not None:
                    _window_rows_cache[key_info[0]] = est_rows
            elif est_rows is None and not defer_agg_rollup:
                est_rows = _hs_estimated_window_rows(
                    service.client, service.service_id, scope.start, scope.end, query_aggregates=True
                )
            if est_rows is not None:
                row_stride = _network_row_count_stride(est_rows)
                if row_stride > 1:
                    stride = max(stride, row_stride)
                elif stride > 1 and span_s <= 86400.0:
                    stride = 1
            elif need_budget and stride == 1 and span_s >= 1800 and not os.getenv("PYTEST_CURRENT_TEST"):
                if _hs_window_exceeds_exact_budget(service.client, service.service_id, scope.start, scope.end):
                    stride = 4
        candidates: tuple[tuple[str, bool, Callable[[], Any]], ...] = (
            (
                "_combined_tls_ips",
                use_combined_tls_ips,
                lambda: _sec_combined_tls_ips(
                    service,
                    scope,
                    mask_ips,
                    sec_base_key,
                    stride=stride,
                    breakdown_sections=coalesced_breakdowns,
                    fold_overview=fold_overview_in_tls_ips,
                    include_unenriched_vb=include_unenriched_vb and fold_overview_in_tls_ips,
                ),
            ),
            *(
                (
                    spec.section,
                    want(spec.section) and spec.section not in coalesced_breakdown_set,
                    (lambda sp=spec: _run_breakdown(service, scope, sp, stride=stride)),
                )
                for spec in SECURITY_BREAKDOWN_SPECS.values()
            ),
            (
                "_combined_agg_rollup",
                use_combined_agg_rollup and not prefetch_agg_rollup,
                lambda: _sec_combined_agg_rollup(
                    service,
                    scope,
                    wanted_agg_rollup,
                    sec_base_key,
                    bucket_seconds=bucket_seconds,
                    include_total_rows=can_prefetch_agg_rollup and not prefetch_agg_rollup,
                ),
            ),
            (
                "_combined_overview",
                use_combined_overview and not fold_overview_in_tls_ips,
                lambda: _sec_combined_overview(
                    service,
                    scope,
                    sec_base_key,
                    bucket_seconds=bucket_seconds,
                    include_agg_metrics=not agg_eligible,
                    include_verified_bots=fold_vb_in_overview,
                    include_unenriched_vb=include_unenriched_vb,
                    stride=stride,
                ),
            ),
            (
                "fingerprint_coverage",
                want("fingerprint_coverage")
                and "fingerprint_coverage" not in combined_agg_set
                and not (use_combined_overview and not agg_eligible),
                lambda: _fingerprint_coverage(service, scope),
            ),
            (
                "req_size_dist",
                want("req_size_dist") and not use_combined_overview,
                lambda: _req_size_dist(service, scope),
            ),
            (
                "top_ips_header",
                want("top_ips_header") and not use_combined_tls_ips,
                lambda: _top_ips_header(service, scope, mask_ips),
            ),
            (
                "ipv6_adoption",
                want("ipv6_adoption")
                and "ipv6_adoption" not in combined_agg_set
                and not (use_combined_overview and not agg_eligible),
                lambda: _ipv6_adoption(service, scope),
            ),
            (
                "proxy_dist",
                want("proxy_dist")
                and "proxy_dist" not in combined_agg_set
                and not (use_combined_overview and not agg_eligible),
                lambda: _proxy_dist(service, scope),
            ),
            (
                "conn_reuse_dist",
                want("conn_reuse_dist") and not use_combined_overview,
                lambda: _conn_reuse_dist(service, scope),
            ),
            (
                "verified_bots_ts",
                want("verified_bots_ts") and "verified_bots_ts" not in combined_agg_set and not fold_vb_in_overview,
                lambda: _verified_bots_ts(service, scope, bucket_seconds),
            ),
            (
                "ngwaf_configured",
                want_any_ngwaf,
                lambda: _ngwaf_configured(service),
            ),
            (
                "_combined_ngwaf",
                use_combined_ngwaf,
                lambda: _sec_combined_ngwaf(
                    service,
                    scope,
                    bucket_seconds,
                    sec_base_key,
                    allow_unenriched_fallback=not use_combined_overview,
                ),
            ),
            (
                "ngwaf_verified_bots",
                want_any_ngwaf and not use_combined_ngwaf,
                lambda: _ngwaf_verified_bots(service, scope),
            ),
            (
                "ngwaf_verified_bots_ts",
                want_any_ngwaf and not use_combined_ngwaf,
                lambda: _ngwaf_verified_bots_ts(service, scope, bucket_seconds),
            ),
            ("wellknown_bots", want("wellknown_bots"), lambda: _wellknown_bots(service, scope, stride=stride)),
            ("bot_efficiency", want("bot_efficiency"), lambda: _bot_efficiency(service, scope, stride=stride)),
            ("_top_bots", want("top_bots"), lambda: _top_bots(service, scope)),
            ("_proxies", want("proxies"), lambda: _proxies(service, scope, mask_ips, stride=stride)),
        )
        tasks = [
            (
                k,
                fn
                if k in ("_combined_overview", "_combined_agg_rollup", "_combined_ngwaf", "_combined_tls_ips")
                else _wrap_sec(k, fn),
            )
            for k, w, fn in candidates
            if w
        ]

        def source_for(key: str) -> Literal["fact", "projection", "mixed", "unknown"]:
            if key == "ngwaf_configured":
                return "unknown"
            if key == "_top_bots" and not scope.filtered:
                return "mixed"
            if key == "_combined_agg_rollup":
                return "projection"
            if agg_eligible and key in _AGG_ROLLUP_KEYS:
                return "projection"
            if vb_agg_eligible and key == "verified_bots_ts":
                return "projection"
            return (
                "projection"
                if (key.startswith("ngwaf_") or key == "_combined_ngwaf") and not scope.filtered
                else "fact"
            )

        unenriched_vb = 0
        for k, val in trace.run_parallel(
            tasks,
            source=source_for,
            activity=lambda k: "overhead" if k == "ngwaf_configured" else "compute",
            max_workers=4,
            thread_name_prefix="hs-sec",
        ).items():
            if k == "_top_bots":
                res.update(bots=val["bots"], ngwaf_bots=val["ngwaf_bots"])
            elif k == "_proxies":
                res.update(val)
            elif k == "_combined_overview":
                unenriched_vb = int(val.get("_unenriched_vb") or 0)
                for ok in overview_keys:
                    if ok in val and want(ok):
                        res[ok] = val[ok]
            elif k == "_combined_tls_ips" and fold_overview_in_tls_ips:
                unenriched_vb = int(val.pop("_unenriched_vb", 0) or 0)
                for bk, bv in val.items():
                    if bk in ("req_size_dist", "conn_reuse_dist") and not want(bk):
                        continue
                    res[bk] = bv
            elif k == "_combined_agg_rollup":
                raw_total = val.pop("_total_rows", None)
                if raw_total is not None and is_real_ch:
                    from backend.high_scale.network import _window_rows_cache, _window_rows_cache_key

                    if (
                        key_info := _window_rows_cache_key(service.client, service.service_id, scope.start, scope.end)
                    ) is not None:
                        _window_rows_cache[key_info[0]] = float(raw_total)
                res.update(val)
            elif k in ("_combined_ngwaf", "_combined_tls_ips"):
                res.update(val)
            else:
                res[k] = val
        if (
            use_combined_ngwaf
            and use_combined_overview
            and unenriched_vb > 0
            and is_real_clickhouse_client(service.client)
        ):
            fb_totals, fb_wk, fb_cat, fb_ts = trace.run(
                "_combined_ngwaf_fallback",
                lambda: _resolve_unenriched_ngwaf_bots(service, scope, bucket_seconds),
                source="fact",
            )
            if fb_totals:
                merged_totals: dict[str, int] = {}
                merged_wk: dict[str, str] = {}
                merged_cat: dict[str, str] = {}
                for r in res.get("ngwaf_verified_bots") or []:
                    bname = str(r.bot_name if hasattr(r, "bot_name") else r.get("bot_name") or "")
                    if not bname:
                        continue
                    rc = int(r.request_count if hasattr(r, "request_count") else r.get("request_count") or 0)
                    wk = str(
                        (r.wellknown_bot_name if hasattr(r, "wellknown_bot_name") else r.get("wellknown_bot_name"))
                        or ""
                    )
                    cat = str((r.category if hasattr(r, "category") else r.get("category")) or "")
                    merged_totals[bname] = merged_totals.get(bname, 0) + rc
                    if wk and bname not in merged_wk:
                        merged_wk[bname] = wk
                    if cat and bname not in merged_cat:
                        merged_cat[bname] = cat
                for name, total in fb_totals.items():
                    merged_totals[name] = merged_totals.get(name, 0) + total
                    if fb_wk.get(name) and name not in merged_wk:
                        merged_wk[name] = fb_wk[name]
                    if fb_cat.get(name) and name not in merged_cat:
                        merged_cat[name] = fb_cat[name]
                bots_rows = [
                    shape_security_ngwaf_bot_row(name, merged_wk.get(name, ""), merged_cat.get(name, ""), total)
                    for name, total in sorted(merged_totals.items(), key=lambda kv: kv[1], reverse=True)
                ]
                ts_counts: dict[tuple[str, str], int] = {}
                for r in res.get("ngwaf_verified_bots_ts") or []:
                    t = str(r.time if hasattr(r, "time") else r.get("time") or "")
                    b = str(r.bot_name if hasattr(r, "bot_name") else r.get("bot_name") or "")
                    c = int(r.count if hasattr(r, "count") else r.get("count") or 0)
                    ts_counts[(t, b)] = ts_counts.get((t, b), 0) + c
                for r in fb_ts:
                    ts_key = (str(r["time"]), str(r["bot_name"]))
                    ts_counts[ts_key] = ts_counts.get(ts_key, 0) + int(r["count"])
                ts_rows = [{"time": t, "bot_name": b, "count": c} for (t, b), c in sorted(ts_counts.items())]
                res["ngwaf_verified_bots"] = bots_rows
                res["ngwaf_verified_bots_ts"] = ts_rows
                _populate_sec_memo_bundle(
                    sec_base_key,
                    {"ngwaf_verified_bots": bots_rows, "ngwaf_verified_bots_ts": ts_rows},
                )
        if stride > 1:
            res["_approx"] = True
            res["_approx_note"] = f"Security counts are sampled at 1/{stride} and scaled."
        else:
            res["_approx"] = False
        res["rdns_verification_available"] = True
        res["section_timings"] = trace.timings()
        _security_memo.put(memo_key, dict(res))
        return res

    return SecurityAggregatesResponse.with_telemetry(**_security_memo.coalesce(f"hs_security_agg:{memo_key}", _compute))


def _top_bots(
    service: HighScaleService,
    scope: _Scope,
    n: int = 10,
    *,
    prefetched_ua_rows: Future[list[tuple[str, int]] | None] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if is_real_ch and scope.start is not None and scope.end is not None:
        memo_key = _memo_key(
            service.service_id,
            {
                "ep": "hs_sec_top_bots_inner",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(scope.start),
                "e": normalize_cache_bound(scope.end),
                "n": n,
                "w": scope.where,
                "p": sorted((k, str(v)) for k, v in scope.params.items() if k not in ("start", "end")),
                "t": request_aggregates_read_table(),
            },
            table=scope.table,
        )
        if (cached := _security_memo.get(memo_key)) is not None:
            return cached

    from backend.high_scale.aggregate_query import (
        _CLEAN_PAIRS_REF,
        _hourly_edge_time_clause,
        _hourly_rollup_plan_cte,
        _hourly_rollup_v2_sql,
        _resolve_hourly_rollup_plan,
        can_use_hourly_rollup,
        hourly_rollup_params,
        hourly_rollup_sql,
    )

    agg_table = request_aggregates_read_table()
    hourly_bounds = (
        can_use_hourly_rollup(service.client, "request", scope.start, scope.end) if not scope.filtered else None
    )
    w = _request_weight_expr(scope.table)
    if scope.filtered:
        ua_sql = (
            f"SELECT custom_fields['ua'] AS ua, sum({w}) AS cnt FROM {scope.table} "
            "WHERE __WHERE__ AND custom_fields['ua'] != '' "
            "GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {ua_limit:UInt32}"
        )
        ua_extra_params: dict[str, Any] = {}
    elif hourly_bounds is not None and scope.start is not None and scope.end is not None:
        h_start, h_end = hourly_bounds
        edge_clause = _hourly_edge_time_clause(scope.start, scope.end, h_start, h_end)
        plan = _resolve_hourly_rollup_plan(
            service.client,
            service.service_id,
            h_start,
            h_end,
            query_tag="hs_security:top_bots_ua_plan",
        )
        cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
        union_sql = (
            _hourly_rollup_v2_sql(
                select=f"value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt",
                where="dimension='ua' AND value != ''",
                group_by="ua",
                plan=plan,
                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
            if plan is not None
            else hourly_rollup_sql(
                service.client,
                service.service_id,
                select=f"value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt",
                where="dimension='ua' AND value != ''",
                group_by="ua",
            )
        )
        if edge_clause is not None:
            union_sql += (
                f" UNION ALL SELECT value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND dimension='ua' AND value != '' AND {edge_clause} "
                f"AND {visible_publication_fence_sql('request_aggregate')} "
                "GROUP BY ua"
            )
        ua_sql = (
            f"{cte_prefix}SELECT ua, sum(cnt) AS cnt FROM ({union_sql}) "
            "GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {ua_limit:UInt32}"
        )
        ua_extra_params = hourly_rollup_params(h_start, h_end)
    else:
        from backend.high_scale.value_rollup import split_minute_window

        int_start, int_end, edges = split_minute_window(scope.start, scope.end)
        if not edges:
            ua_sql = (
                f"SELECT value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt FROM {agg_table} "
                f"WHERE {_UA_PROJECTION_WHERE} AND value != '' GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {{ua_limit:UInt32}}"
            )
            ua_extra_params = {}
        elif int_start < int_end:
            ua_extra_params = {"int_start": int_start, "int_end": int_end}
            raw_edge_clause = _edge_ts_clause(edges, ua_extra_params)
            fact_fence = visible_publication_fence_sql(
                "request", client=service.client, service_id=service.service_id, table=scope.table
            )
            ua_sql = (
                f"SELECT ua, sum(cnt) AS cnt FROM ("
                f"SELECT value AS ua, sum({_REQUEST_AGG_WEIGHT}) AS cnt FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} "
                "AND dimension='ua' AND value != '' "
                "AND bucket_start >= {int_start:DateTime64(3)} AND bucket_start < {int_end:DateTime64(3)} "
                "GROUP BY ua "
                f"UNION ALL SELECT custom_fields['ua'] AS ua, sum({w}) AS cnt FROM {scope.table} "
                f"WHERE service_id={{service_id:String}} AND {fact_fence} AND {raw_edge_clause} "
                "AND custom_fields['ua'] != '' GROUP BY ua"
                ") GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {ua_limit:UInt32}"
            )
        else:
            ua_sql = (
                f"SELECT custom_fields['ua'] AS ua, sum({w}) AS cnt FROM {scope.table} "
                "WHERE __WHERE__ AND custom_fields['ua'] != '' "
                "GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {ua_limit:UInt32}"
            )
            ua_extra_params = {}
    if hasattr(service.client, "responses"):
        ua_rows = _run(service, scope, "top_bots_ua", ua_sql, ua_limit=_BOT_UA_CLASSIFY_LIMIT, **ua_extra_params)
        ngwaf_rows = _ngwaf_summary(service, scope, limit=n)
        ua_pairs = [(r["ua"], int(round(float(r["cnt"])))) for r in ua_rows]
    elif prefetched_ua_rows is not None and not scope.filtered:
        from backend.utils.telemetry.metrics import get_queries

        get_queries()
        with ThreadPoolExecutor(max_workers=2) as pool:
            ngwaf_fut = pool.submit(
                contextvars.copy_context().run,
                lambda: _ngwaf_summary(service, scope, limit=n),
            )
            shared_ua = prefetched_ua_rows.result()
            if shared_ua is None:
                if memo_key is not None and (cached_after := _security_memo.get(memo_key)) is not None:
                    return cached_after
                ua_rows = _run(
                    service, scope, "top_bots_ua", ua_sql, ua_limit=_BOT_UA_CLASSIFY_LIMIT, **ua_extra_params
                )
                ua_pairs = [(r["ua"], int(round(float(r["cnt"])))) for r in ua_rows]
            else:
                ua_pairs = shared_ua
            ngwaf_rows = ngwaf_fut.result()
    else:
        from backend.utils.telemetry.metrics import get_queries

        get_queries()
        with ThreadPoolExecutor(max_workers=2) as pool:
            ua_fut = pool.submit(
                contextvars.copy_context().run,
                lambda: _run(service, scope, "top_bots_ua", ua_sql, ua_limit=_BOT_UA_CLASSIFY_LIMIT, **ua_extra_params),
            )
            ngwaf_fut = pool.submit(
                contextvars.copy_context().run,
                lambda: _ngwaf_summary(service, scope, limit=n),
            )
            ua_rows = ua_fut.result()
            ngwaf_rows = ngwaf_fut.result()
        ua_pairs = [(r["ua"], int(round(float(r["cnt"])))) for r in ua_rows]
    out = {
        "bots": classify_ua_counts(ua_pairs, n),
        "ngwaf_bots": [
            shape_security_ngwaf_top_bot_row(r["bot_name"], r["bot_cat"], r["request_count"]) for r in ngwaf_rows
        ],
    }
    if memo_key is not None:
        _security_memo.put(memo_key, out)
    return out


def top_bots(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    _prefetched_ua_rows: Future[list[tuple[str, int]] | None] | None = None,
) -> SecurityTopBotsResponse:
    if start_time is None or end_time is None:
        scope = _scope(service, req, start_time, end_time)
        trace = HighScaleSections(service.service_id, "security")
        result = trace.run(
            "top_bots",
            lambda: _top_bots(service, scope, prefetched_ua_rows=_prefetched_ua_rows),
            source="fact" if scope.filtered else "projection",
        )
        return SecurityTopBotsResponse.with_telemetry(
            **cache_result(result, state="bypass", prewarmer=False), section_timings=trace.timings()
        )
    scope = _scope(service, req, start_time, end_time)
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key = _memo_key(
        service.service_id,
        {
            "ep": "hs_security_top_bots",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(scope.start) if is_real_ch else scope.start.isoformat(),
            "e": normalize_cache_bound(scope.end) if is_real_ch else scope.end.isoformat(),
            "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
            "t": request_aggregates_read_table(),
        },
        table=scope.table,
    )
    if (cached := _security_memo.get_with_telemetry(memo_key)) is not None:
        return SecurityTopBotsResponse.with_telemetry(**cached)

    def _compute() -> dict[str, Any]:
        if (cached_inner := _security_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        trace = HighScaleSections(service.service_id, "security")
        result = trace.run(
            "top_bots",
            lambda: _top_bots(service, scope, prefetched_ua_rows=_prefetched_ua_rows),
            source="fact" if scope.filtered else "projection",
        )
        out = {**result, "section_timings": trace.timings()}
        _security_memo.put(memo_key, dict(out))
        return out

    return SecurityTopBotsResponse.with_telemetry(
        **_security_memo.coalesce(f"hs_security_top_bots:{memo_key}", _compute)
    )


_PROXY_SOURCE = (
    "FROM (SELECT client_ip AS ip, custom_fields['pop'] AS pop, country, custom_fields['city'] AS city, "
    "toFloat64OrNull(custom_fields['rtt_min']) AS rtt_min, toFloat64OrNull(custom_fields['tcp_rtt']) AS tcp_rtt, "
    "toFloat64OrNull(custom_fields['lat']) AS lat, toFloat64OrNull(custom_fields['lon']) AS lon, "
    f"toInt64OrNull(custom_fields['asn']) AS asn, {_POP_LAT} AS pop_lat, {_POP_LON} AS pop_lon "
    "FROM request_facts WHERE __WHERE__ AND toFloat64OrNull(custom_fields['rtt_min']) > 0)"
)


def _proxies(service: HighScaleService, scope: _Scope, mask_ips: bool, *, stride: int = 1) -> dict[str, Any]:
    is_real_ch = is_real_clickhouse_client(service.client)
    is_v2 = _is_v2_table(scope.table)
    memo_key: str | None = None
    if is_real_ch and scope.start is not None and scope.end is not None:
        memo_key = _memo_key(
            service.service_id,
            {
                "ep": "hs_sec_proxies_inner",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(scope.start.isoformat()),
                "e": normalize_cache_bound(scope.end.isoformat()),
                "w": scope.where,
                "p": sorted((k, str(v)) for k, v in scope.params.items() if k not in ("start", "end")),
                "m": bool(mask_ips),
            },
            table=scope.table,
        )
        if (cached := _security_memo.cache.get(memo_key)) is not None:
            return cached

    w = _request_weight_expr(scope.table)
    if is_real_ch:
        pk_sample = _security_pk_sample_clause(scope, stride)
        need_geo = "rtt_min IS NOT NULL AND (rtt_min < 200000 OR (tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.2))"
        if is_v2:
            inner_select = (
                f"SELECT {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip, custom_fields['pop'] AS pop, country, custom_fields['city'] AS city, "
                "toFloat64(`_cf_rtt_min`) AS rtt_min, "
                "toFloat64(`_cf_tcp_rtt`) AS tcp_rtt, "
                f"{w} AS _w, "
                f"if({need_geo}, `_cf_lat`, NULL) AS lat, "
                f"if({need_geo}, `_cf_lon`, NULL) AS lon, "
                f"if({need_geo}, toInt64(`_cf_asn`), NULL) AS asn, "
                f"if({need_geo}, {_POP_LAT_FAST}, NULL) AS pop_lat, "
                f"if({need_geo}, {_POP_LON_FAST}, NULL) AS pop_lon "
                f"FROM {scope.table} PREWHERE __WHERE__{pk_sample} AND `_cf_rtt_min` > 0"
            )
            mid_select = "SELECT ip, pop, country, city, "
        else:
            inner_select = (
                "SELECT client_ip, custom_fields['pop'], country, custom_fields['city'], "
                "toFloat64OrNull(custom_fields['rtt_min']) AS rtt_min, "
                "if(custom_fields['tcp_rtt'] != '', toFloat64OrNull(custom_fields['tcp_rtt']), NULL) AS tcp_rtt, "
                f"{w} AS _w, "
                f"if({need_geo}, toFloat64OrNull(custom_fields['lat']), NULL) AS lat, "
                f"if({need_geo}, toFloat64OrNull(custom_fields['lon']), NULL) AS lon, "
                f"if({need_geo}, toInt64OrNull(custom_fields['asn']), NULL) AS asn, "
                f"if({need_geo}, {_POP_LAT_FAST}, NULL) AS pop_lat, "
                f"if({need_geo}, {_POP_LON_FAST}, NULL) AS pop_lon "
                f"FROM {scope.table} PREWHERE __WHERE__{pk_sample} AND custom_fields['rtt_min'] != ''"
            )
            mid_select = "SELECT client_ip AS ip, custom_fields['pop'] AS pop, country, custom_fields['city'] AS city, "
        proxies_sql = (
            "SELECT "
            "uniqCombined64If(ip, is_tunnel OR is_imp) AS active_proxies_count, "
            "sumIf(_w, is_tunnel OR is_imp) AS total_requests_count, "
            "uniqCombined64If(ip, is_imp) AS distance_mismatches_count, "
            "sumIf(_w, is_tunnel) AS q_tunnel, "
            "sumIf(_w, NOT is_tunnel AND tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.7) AS q_wifi, "
            "sumIf(_w, rtt_min > 0 AND tcp_rtt > 0) AS q_total, "
            "sumMap(if(is_tunnel, [ifNull(asn, -1)], []), if(is_tunnel, [_w], [])) AS isp_map, "
            "groupArraySortedIf(100)("
            "tuple("
            "multiIf(is_imp OR is_tunnel, toUInt8(0), is_med, toUInt8(1), toUInt8(2)), "
            "-ifNull(distance_km, -1e9), "
            "ip, asn, rtt_min / 1000.0, tcp_rtt / 1000.0, distance_km, pop, lat, lon, pop_lat, pop_lon, "
            "toUInt8(is_imp), multiIf(is_imp, 'High', is_tunnel, 'High', is_med, 'Medium', 'Low'), country, city"
            "), rtt_min IS NOT NULL AND (is_imp OR is_med)"
            ") AS top_clients "
            "FROM ("
            "SELECT ip, pop, country, city, rtt_min, tcp_rtt, _w, lat, lon, asn, pop_lat, pop_lon, "
            "distance_km, is_tunnel, is_med, "
            "ifNull(rtt_min < 200000 AND lat IS NOT NULL AND lon IS NOT NULL AND distance_km > (rtt_min / 1000.0 * 100.0 + 150.0), 0) AS is_imp "
            "FROM ("
            f"{mid_select}"
            "rtt_min, tcp_rtt, _w, lat, lon, asn, pop_lat, pop_lon, "
            f"if({need_geo} AND lat IS NOT NULL AND lon IS NOT NULL, {_DISTANCE_KM_FAST}, NULL) AS distance_km, "
            f"{_TUNNEL} AS is_tunnel, "
            "ifNull(tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.2, 0) AS is_med "
            "FROM ("
            f"{inner_select}"
            ") WHERE rtt_min > 0))"
        )
        comb_rows = _run(service, scope, "proxies_combined", proxies_sql)
        comb = comb_rows[0] if comb_rows else {}
        stat = {
            "active_proxies_count": int(comb.get("active_proxies_count") or 0),
            "total_requests_count": int(round(float(comb.get("total_requests_count") or 0.0) * stride)),
            "distance_mismatches_count": int(comb.get("distance_mismatches_count") or 0),
        }
        q_tunnel = int(round(float(comb.get("q_tunnel") or 0.0) * stride))
        q_wifi = int(round(float(comb.get("q_wifi") or 0.0) * stride))
        q_total = int(round(float(comb.get("q_total") or 0.0) * stride))
        q_direct = max(0, q_total - q_tunnel - q_wifi)
        q_candidates: list[dict[str, Any]] = [
            {"type": "Direct Connection", "count": q_direct},
            {"type": "WiFi / Mobile", "count": q_wifi},
            {"type": "Active Tunnel / Proxy", "count": q_tunnel},
        ]
        quality_rows = sorted(
            [r for r in q_candidates if int(r["count"]) > 0],
            key=lambda x: int(x["count"]),
            reverse=True,
        )
        isp_rows = [
            {"asn": None if int(a) == -1 else int(a), "count": int(round(float(cnt) * stride))}
            for a, cnt in sorted(_unpack_summap(comb.get("isp_map")), key=lambda kv: kv[1], reverse=True)[:10]
            if cnt > 0
        ]
        client_rows = []
        for item in comb.get("top_clients") or []:
            seq = list(item.values()) if isinstance(item, Mapping) else item
            if len(seq) >= 16:
                client_rows.append(
                    {
                        "ip": seq[2],
                        "asn": seq[3],
                        "rtt_min_ms": seq[4],
                        "tcp_rtt_ms": seq[5],
                        "distance_km": seq[6],
                        "pop": seq[7],
                        "client_lat": seq[8],
                        "client_lon": seq[9],
                        "pop_lat": seq[10],
                        "pop_lon": seq[11],
                        "impossible_distance": seq[12],
                        "risk_level": seq[13],
                        "country": seq[14],
                        "city": seq[15],
                    }
                )
    else:
        proxy_source = _proxy_source(scope.table)
        rtt_min_col = "toFloat64(`_cf_rtt_min`)" if is_v2 else "toFloat64OrNull(custom_fields['rtt_min'])"
        tcp_rtt_col = "toFloat64(`_cf_tcp_rtt`)" if is_v2 else "toFloat64OrNull(custom_fields['tcp_rtt'])"
        asn_col = "toInt64(`_cf_asn`)" if is_v2 else "toInt64OrNull(custom_fields['asn'])"
        rtt_min_non_empty = "isNotNull(`_cf_rtt_min`)" if is_v2 else "custom_fields['rtt_min'] != ''"

        def _q_stats():
            return _run(
                service,
                scope,
                "proxy_stats",
                f"SELECT uniqExactIf(ip, {_TUNNEL} OR {_IMPOSSIBLE_DISTANCE}) AS active_proxies_count, "
                f"sumIf(_w, {_TUNNEL} OR {_IMPOSSIBLE_DISTANCE}) AS total_requests_count, "
                f"uniqExactIf(ip, {_IMPOSSIBLE_DISTANCE}) AS distance_mismatches_count "
                f"{proxy_source.replace('SELECT ', f'SELECT {w} AS _w, ', 1)}",
            )

        def _q_quality():
            return _run(
                service,
                scope,
                "traffic_quality",
                "SELECT multiIf(rtt_min / tcp_rtt < 0.1, 'Active Tunnel / Proxy', "
                "rtt_min / tcp_rtt < 0.7, 'WiFi / Mobile', 'Direct Connection') AS type, sum(_w) AS count "
                f"FROM (SELECT {rtt_min_col} AS rtt_min, "
                f"{tcp_rtt_col} AS tcp_rtt, {w} AS _w FROM {scope.table} WHERE __WHERE__) "
                "WHERE rtt_min > 0 AND tcp_rtt > 0 GROUP BY type ORDER BY count DESC",
            )

        def _q_isps():
            return _run(
                service,
                scope,
                "suspicious_isps",
                "SELECT asn, sum(_w) AS count FROM ("
                f"SELECT {rtt_min_col} AS rtt_min, "
                f"{tcp_rtt_col} AS tcp_rtt, "
                f"{asn_col} AS asn, {w} AS _w "
                f"FROM {scope.table} WHERE __WHERE__ AND {rtt_min_non_empty}"
                f") WHERE {_TUNNEL} GROUP BY asn ORDER BY count DESC LIMIT 10",
            )

        def _q_clients():
            return _run(
                service,
                scope,
                "active_clients",
                f"SELECT ip, asn, rtt_min / 1000.0 AS rtt_min_ms, tcp_rtt / 1000.0 AS tcp_rtt_ms, {_DISTANCE_KM} AS distance_km, "
                f"pop, lat AS client_lat, lon AS client_lon, pop_lat, pop_lon, {_IMPOSSIBLE_DISTANCE} AS impossible_distance, "
                f"multiIf({_IMPOSSIBLE_DISTANCE}, 'High', {_TUNNEL}, 'High', "
                "ifNull(tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.2, 0), 'Medium', 'Low') AS risk_level, country, city "
                f"{proxy_source} WHERE rtt_min IS NOT NULL AND ({_IMPOSSIBLE_DISTANCE} OR ifNull(tcp_rtt > 0 AND rtt_min / tcp_rtt < 0.2, 0)) "
                "ORDER BY multiIf(risk_level = 'High', 0, risk_level = 'Medium', 1, 2), distance_km DESC LIMIT 100",
            )

        with ThreadPoolExecutor(max_workers=4, thread_name_prefix="hs-proxies") as pool:
            futs = [
                pool.submit(contextvars.copy_context().run, fn) for fn in (_q_stats, _q_quality, _q_isps, _q_clients)
            ]
            stats, quality_rows, isp_rows, client_rows = [f.result() for f in futs]

        raw_stat = stats[0] if stats else {}
        stat = (
            {
                **raw_stat,
                "total_requests_count": int(round(float(raw_stat.get("total_requests_count") or 0.0))),
            }
            if raw_stat
            else {}
        )
        quality_rows = [{**r, "count": int(round(float(r.get("count") or 0.0)))} for r in quality_rows]
        isp_rows = [{**r, "count": int(round(float(r.get("count") or 0.0)))} for r in isp_rows]
    raw_clients = [
        {
            "ip": r["ip"],
            "asn": r.get("asn"),
            "rtt_min_ms": round(float(r["rtt_min_ms"]), 2),
            "tcp_rtt_ms": _flt(r["tcp_rtt_ms"], 2),
            "distance_km": _flt(r["distance_km"], 1),
            "pop": r["pop"] or None,
            "client_lat": _flt(r["client_lat"], 4),
            "client_lon": _flt(r["client_lon"], 4),
            "pop_lat": float(r["pop_lat"]),
            "pop_lon": float(r["pop_lon"]),
            "impossible_distance": bool(int(r["impossible_distance"])),
            "risk_level": r["risk_level"],
            "country": r["country"] or None,
            "city": r["city"] or None,
        }
        for r in client_rows
    ]
    out = finish_security_proxies(scope.service_id, stat, quality_rows, isp_rows, raw_clients, mask_ips)
    if memo_key is not None:
        _security_memo.cache[memo_key] = out
    return out


def get_proxies_data(
    service: HighScaleService, req: Any, start_time: str | None, end_time: str | None, *, mask_ips: bool = False
) -> dict[str, Any]:
    scope = _scope(service, req, start_time, end_time)
    trace = HighScaleSections(service.service_id, "security")
    return {
        **trace.run("proxies", lambda: _proxies(service, scope, mask_ips), source="fact"),
        "_section_timings": trace.timings(),
    }


def get_security_threat_intel(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    filters: Mapping[str, Any] | None = None,
) -> Any:
    import json as _json
    from types import SimpleNamespace

    from backend.models.analytics import ThreatIntelListResponse

    req = SimpleNamespace(filters=dict(filters)) if filters else None
    scope = _scope(service, req, start_time, end_time)
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if is_real_ch and scope.start is not None and scope.end is not None:
        memo_key = _memo_key(
            service.service_id,
            {
                "ep": "hs_security_threat_intel",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(scope.start.isoformat()),
                "e": normalize_cache_bound(scope.end.isoformat()),
                "f": _json.dumps(dict(filters), sort_keys=True, default=str) if filters else "",
            },
            table=scope.table,
        )
        if (cached := _security_memo.get_with_telemetry(memo_key)) is not None:
            return ThreatIntelListResponse.with_telemetry(**cached)

    def _compute_ti() -> dict[str, Any]:
        if memo_key is not None and (cached_inner := _security_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        insight_mask_expr = (
            "groupBitAnd(`_cf__fla_insight_capture_v1`) AS insight_mask, "
            if _is_v2_table(scope.table)
            else "groupBitAnd(toUInt32OrZero(CAST(custom_fields['_fla_insight_capture_v1'] AS String))) AS insight_mask, "
        )
        w = _request_weight_expr(scope.table)
        rows = _run(
            service,
            scope,
            "threat_intel",
            f"SELECT multiIf(custom_fields['ja3'] != '', custom_fields['ja3'], custom_fields['ja4']) AS tls_fingerprint, "
            f"sum({w}) AS requests, topK(1)(country)[1] AS top_country, "
            "groupBitAnd(capture_v1) AS captured, "
            f"sumIf({w}, custom_fields['waf_logged_rules'] != '' OR custom_fields['waf_blocked_rules'] != '') "
            "AS matched_waf_rules_count, "
            f"if(countIf({_bot_observed_expr(scope.table)}) = count(), round(sumIf({w}, {_is_bot_expr(scope.table)}) * 100.0 / sum({w}), 2), NULL) "
            "AS bot_percentage, "
            f"{insight_mask_expr}"
            f"max(custom_fields['p_type'] != '') AS is_anonymized_proxy FROM {scope.table} "
            "WHERE __WHERE__ AND tls_fingerprint != '' GROUP BY tls_fingerprint ORDER BY requests DESC LIMIT 50",
        )
        out = {
            "data": [
                shape_security_threat_intel_row(
                    r["tls_fingerprint"],
                    int(round(float(r["requests"] or 0.0))),
                    r["top_country"],
                    int(round(float(r["matched_waf_rules_count"] or 0.0)))
                    if float(r["matched_waf_rules_count"] or 0.0) > 0
                    or covers(int(r.get("captured") or 0), *WAF_RULE_FIELDS)
                    else None,
                    r["bot_percentage"],
                    r["is_anonymized_proxy"]
                    if int(r["is_anonymized_proxy"] or 0)
                    or (
                        covers(int(r.get("captured") or 0), "map_verified")
                        and int(r.get("insight_mask") or 0) & PROXY_TYPE_OBSERVED
                    )
                    else None,
                )
                for r in rows
            ]
        }
        if memo_key is not None:
            _security_memo.put(memo_key, dict(out))
        return out

    if memo_key is not None:
        return ThreatIntelListResponse.with_telemetry(
            **_security_memo.coalesce(f"hs_security_ti:{memo_key}", _compute_ti)
        )
    return _compute_ti()


@dataclass(frozen=True)
class SecurityProjection:
    dimension_rows: tuple[dict[str, Any], ...]


@dataclass
class _SecurityAccumulator:
    requests: int = 0
    wellknown_bot_name: str = ""
    bot_category: str = ""
    verified_count: int = 0
    impersonator_count: int = 0
    unverified_count: int = 0
    w_requests: float = 0.0
    w_verified_count: float = 0.0
    w_impersonator_count: float = 0.0
    w_unverified_count: float = 0.0


_UNSET: Any = object()


def _accumulate_security_row(
    dimensions: dict[tuple[datetime, str, str], _SecurityAccumulator],
    row: Mapping[str, Any],
    bucket: datetime,
    *,
    ngwaf_bot: Any = _UNSET,
) -> None:
    bot = _text(row.get("_ngwaf_bot_name")) if ngwaf_bot is _UNSET else ngwaf_bot
    if not bot:
        return
    from backend.high_scale.sampling import canonical_sample_prob

    state = _text(row.get("ngwaf_bot_verification_state", "unverified"))
    weight = 1.0 / canonical_sample_prob(row.get("sample_prob"))
    acc = dimensions[(bucket, "ngwaf_bot", bot)]
    acc.requests += 1
    acc.verified_count += int(state == "verified")
    acc.impersonator_count += int(state == "impersonator")
    acc.unverified_count += int(state not in ("verified", "impersonator"))
    acc.w_requests += weight
    if state == "verified":
        acc.w_verified_count += weight
    elif state == "impersonator":
        acc.w_impersonator_count += weight
    else:
        acc.w_unverified_count += weight
    acc.wellknown_bot_name = acc.wellknown_bot_name or _text(row.get("_ngwaf_wellknown_bot_name"))
    acc.bot_category = acc.bot_category or _text(row.get("_ngwaf_bot_category"))


def _finalize_security_projection(
    dimensions: dict[tuple[datetime, str, str], _SecurityAccumulator],
    *,
    emit_weighted: bool = False,
) -> SecurityProjection:
    return SecurityProjection(
        dimension_rows=tuple(
            _security_dimension_row(b, d, v, acc, emit_weighted=emit_weighted)
            for (b, d, v), acc in sorted(dimensions.items())
        )
    )


def build_security_projection_rows(
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool = False,
) -> SecurityProjection:
    dimensions: dict[tuple[datetime, str, str], _SecurityAccumulator] = defaultdict(_SecurityAccumulator)
    for row in rows:
        if (bucket := _bucket(row.get("timestamp"))) is None:
            continue
        _accumulate_security_row(dimensions, row, bucket)
    return _finalize_security_projection(dimensions, emit_weighted=emit_weighted)


def _security_dimension_row(
    bucket: datetime,
    dimension: str,
    value: str,
    acc: _SecurityAccumulator,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "dimension": dimension,
        "value": value,
        "requests": acc.requests,
        "wellknown_bot_name": acc.wellknown_bot_name,
        "bot_category": acc.bot_category,
        "verified_count": acc.verified_count,
        "impersonator_count": acc.impersonator_count,
        "unverified_count": acc.unverified_count,
    }
    if emit_weighted:
        row.update(
            {
                "w_requests": acc.w_requests,
                "w_verified_count": acc.w_verified_count,
                "w_impersonator_count": acc.w_impersonator_count,
                "w_unverified_count": acc.w_unverified_count,
            }
        )
    return row


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "security", sys.modules[__name__])
