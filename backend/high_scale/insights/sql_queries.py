"""ClickHouse SQL templates, column mappings, and detection builders for high-scale insights."""

from __future__ import annotations

import ipaddress
import math
import re
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from backend.core import json_compat
from backend.core.cache_state import ch_outcome_in, ch_ratio_predicates
from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.clickhouse.params import _parameter
from backend.core.insight_definitions import insight_result_limit
from backend.high_scale._common import (
    _V2_FLOAT_NULL_KEYS,
    _V2_INT_CF_KEYS,
    _V2_TYPED_CF_KEYS,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    clickhouse_string_literal,
    pk_range_or_expr,
    v2_typed_cf_string_expr,
    visible_fact_clauses,
)
from backend.high_scale.sampling import (
    clickhouse_sample_weight_sql,
    weight_clickhouse_counts,
)
from backend.repositories.insights.shaping import NEW_PROBES
from backend.repositories.insights.shaping import fingerprint_column as _fingerprint_column
from backend.utils.date_utils import to_utc_epoch_s

COLUMNS: dict[str, str] = {
    "timestamp": "event_timestamp",
    "url": "url",
    "country": "country",
    "ip": "client_ip",
    "status": "toInt32OrNull(custom_fields['status'])",
    "ost": "toInt32OrNull(custom_fields['ost'])",
    "cache": "custom_fields['cache']",
    "elapsed": "toFloat64OrNull(custom_fields['elapsed'])",
    "ottfb": "toFloat64OrNull(custom_fields['ottfb'])",
    "oconnect_ms": "toFloat64OrNull(custom_fields['oconnect_ms'])",
    "oretries": "toInt32OrNull(custom_fields['oretries'])",
    "oip": "custom_fields['oip']",
    "ua": "custom_fields['ua']",
    "referer": "custom_fields['referer']",
    "method": "custom_fields['method']",
    "p_type": "custom_fields['p_type']",
    "c_type": "custom_fields['c_type']",
    "c_speed": "custom_fields['c_speed']",
    "transport": "custom_fields['transport']",
    "pop": "custom_fields['pop']",
    "server_region": "custom_fields['server_region']",
    "ja3": "custom_fields['ja3']",
    "ja4": "custom_fields['ja4']",
    "tls_ciphers_sha": "custom_fields['tls_ciphers_sha']",
    "edge_sid": "custom_fields['edge_sid']",
    "resp_header_content_encoding": "custom_fields['resp_header_content_encoding']",
    "asn": "toInt64OrNull(custom_fields['asn'])",
    "metro": "custom_fields['metro']",
    "city": "custom_fields['city']",
    "region": "custom_fields['region']",
    "delivery_rate": "toFloat64OrNull(custom_fields['delivery_rate'])",
    "resp_bytes": "toInt64OrNull(custom_fields['resp_bytes'])",
    "req_header_bytes": "toInt64OrZero(custom_fields['req_header_bytes'])",
    "conn_requests": "toInt64OrNull(custom_fields['conn_requests'])",
    "sec": "toInt64(toUnixTimestamp(event_timestamp))",
    "rid": "custom_fields['rid']",
    "prid": "custom_fields['prid']",
    "edge": "custom_fields['edge']",
    "ploss": "toFloat64OrNull(custom_fields['ploss'])",
    "rtt_var": "toFloat64OrNull(custom_fields['rtt_var'])",
    "retrans": "toFloat64OrNull(custom_fields['retrans'])",
    "ttl": "toFloat64OrNull(custom_fields['ttl'])",
    "hits": "toFloat64OrNull(custom_fields['hits'])",
    "age": "toFloat64OrNull(custom_fields['age'])",
    "lat": "toFloat64OrNull(custom_fields['lat'])",
    "lon": "toFloat64OrNull(custom_fields['lon'])",
    "tcp_rtt": "toFloat64OrNull(custom_fields['tcp_rtt'])",
    "chrome_version": r"extract(custom_fields['ua'], 'Chrome/([0-9]+)\\.')",
    "signal": (
        "arrayJoin(arrayFilter(s -> s != '' AND upper(s) != 'BOT-ANALYSIS' "
        "AND NOT startsWith(upper(s), 'VERIFIED-BOT') "
        "AND NOT startsWith(upper(s), 'SUSPECTED-') "
        "AND NOT startsWith(upper(s), 'SITE.') "
        "AND upper(s) NOT IN ('DATACENTER', 'SITE-FLAGGED-IP', 'TOR-EXIT', 'CORPORATE-PROXY', 'RESIDENTIAL-PROXY', 'PUBLIC-PROXY', 'VPN'), "
        "arrayMap(s -> trim(BOTH ' ' FROM s), splitByChar(',', custom_fields['waf_sig']))))"
    ),
}

from backend.core.catalog import LOG_FIELD_CATALOG as _LOG_FIELD_CATALOG

_INSIGHT_INT_SQL_TYPES = frozenset(
    {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"}
)
_INSIGHT_FLOAT_SQL_TYPES = frozenset({"FLOAT", "DOUBLE"})
for _catalog_entry in _LOG_FIELD_CATALOG:
    _fid = str(_catalog_entry["id"])
    if _catalog_entry.get("group") in ("METRICS", "VIRTUAL", "INTERNAL") or _fid in COLUMNS:
        continue
    _sty = str(_catalog_entry.get("sql_type", "VARCHAR")).upper()
    if _sty in _INSIGHT_INT_SQL_TYPES:
        COLUMNS[_fid] = f"toInt64OrNull(custom_fields['{_fid}'])"
    elif _sty in _INSIGHT_FLOAT_SQL_TYPES:
        COLUMNS[_fid] = f"toFloat64OrNull(custom_fields['{_fid}'])"
    else:
        COLUMNS[_fid] = f"custom_fields['{_fid}']"

_V2_SAMPLE_WEIGHT_SQL = (
    "ifNull(if(isFinite(`_cf_sample_prob`) "
    "AND `_cf_sample_prob` > 0 "
    "AND `_cf_sample_prob` <= 1, "
    "1.0 / `_cf_sample_prob`, 1.0), 1.0)"
)
_V2_COLUMNS: dict[str, str] = {
    "ip": REQUEST_FACTS_V2_CLIENT_IP_SQL,
    "status": "toInt32(`_cf_status`)",
    "ost": "toInt32(`_cf_ost`)",
    "elapsed": "toFloat64(`_cf_elapsed`)",
    "ottfb": "toFloat64(`_cf_ottfb`)",
    "oconnect_ms": "toFloat64(`_cf_oconnect_ms`)",
    "oretries": "toInt32(`_cf_oretries`)",
    "asn": "toInt64(`_cf_asn`)",
    "metro": "ifNull(toString(`_cf_metro`), '')",
    "delivery_rate": "toFloat64(`_cf_delivery_rate`)",
    "resp_bytes": "toInt64(`_cf_resp_bytes`)",
    "req_header_bytes": "ifNull(toInt64(`_cf_req_header_bytes`), toInt64(0))",
    "conn_requests": "toInt64(`_cf_conn_requests`)",
    "edge": "multiIf(`_cf_edge` = 1, 'true', `_cf_edge` = 0, 'false', '')",
    "ploss": "`_cf_ploss`",
    "rtt_var": "toFloat64(`_cf_rtt_var`)",
    "retrans": "toFloat64(`_cf_retrans`)",
    "ttl": "`_cf_ttl`",
    "hits": "toFloat64(`_cf_hits`)",
    "age": "`_cf_age`",
    "lat": "`_cf_lat`",
    "lon": "`_cf_lon`",
    "tcp_rtt": "toFloat64(`_cf_tcp_rtt`)",
}
for _col_id, _col_expr in COLUMNS.items():
    if _col_id in _V2_COLUMNS or _col_id not in _V2_TYPED_CF_KEYS:
        continue
    if _col_id in _V2_INT_CF_KEYS and _col_expr.startswith("toInt64OrNull("):
        _V2_COLUMNS[_col_id] = f"toInt64(`_cf_{_col_id}`)"
    elif _col_id in _V2_INT_CF_KEYS and _col_expr.startswith("toFloat64OrNull("):
        _V2_COLUMNS[_col_id] = f"toFloat64(`_cf_{_col_id}`)"
    elif _col_id in _V2_FLOAT_NULL_KEYS and _col_expr.startswith("toFloat64OrNull("):
        _V2_COLUMNS[_col_id] = f"`_cf_{_col_id}`"
    elif _col_id in _V2_FLOAT_NULL_KEYS and _col_expr.startswith("toInt64OrNull("):
        _V2_COLUMNS[_col_id] = f"toInt64(`_cf_{_col_id}`)"
    elif (_typed_str := v2_typed_cf_string_expr(_col_id)) is not None:
        _V2_COLUMNS[_col_id] = _typed_str


def _is_v2_table(table: str | None = None) -> bool:
    return (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE


def _sample_weight_sql(table: str | None = None) -> str:
    return _V2_SAMPLE_WEIGHT_SQL if _is_v2_table(table) else clickhouse_sample_weight_sql()


def _column_expr(column: str, table: str | None = None) -> str:
    if _is_v2_table(table) and column in _V2_COLUMNS:
        return _V2_COLUMNS[column]
    return COLUMNS[column]


def split_visible_fact_clauses(domain: str, *, table: str | None = None) -> tuple[str, str]:
    """Split visibility predicates into primary-key PREWHERE clauses and batch-fence WHERE clauses."""
    clauses = visible_fact_clauses(domain, table=table)
    pk_parts = [c for c in clauses if "batch_id" not in c and "high_scale_batch_publications" not in c]
    fence_parts = [c for c in clauses if c not in pk_parts]
    return " AND ".join(pk_parts), " AND ".join(fence_parts)


def _stale_chrome_in_window_sql(table: str) -> str:
    if table != REQUEST_FACTS_V2_TABLE:
        return _STALE_CHROME_IN_WINDOW
    scope = " AND ".join(visible_fact_clauses("request", table=table))
    return (
        r"chrome_version IN (SELECT extract(custom_fields['ua'], 'Chrome/([0-9]+)\.') FROM "
        f"{table} PREWHERE {scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}__W_SAMPLE__ WHERE {_STALE_CHROME_WIN_FILTER} "
        f"GROUP BY 1 HAVING sum({_sample_weight_sql(table)})__W_SCALE__ >= 500)"
    )


def _shield_in_window_sql(table: str) -> str:
    if table != REQUEST_FACTS_V2_TABLE:
        return _SHIELD_IN_WINDOW
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    return (
        f"(SELECT count() FROM (SELECT 1 FROM {table} "
        f"PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        "AND event_timestamp < {window_end:DateTime64(3)} "
        "AND `_cf_edge` = 1 AND custom_fields['rid'] != '' AND isNotNull(`_cf_ottfb`)"
        f"{fence_where} LIMIT 1)) > 0"
    )


def _prewhere_for_table(insight_id: str, prewhere: str, table: str) -> str:
    if not prewhere or table != REQUEST_FACTS_V2_TABLE:
        return prewhere
    if insight_id == "request_size_anomaly":
        return "isNotNull(`_cf_req_header_bytes`) AND isNotNull(client_ip)"
    if insight_id == "connection_abuse":
        return "isNotNull(`_cf_conn_requests`) AND isNotNull(client_ip)"
    if insight_id == "network_asn_health":
        return "isNotNull(`_cf_asn`)"
    if insight_id == "origin_ip_failure":
        return "`_cf_oip` != '' AND isNotNull(`_cf_ost`)"
    if insight_id == "shield_path_degradation":
        return "isNotNull(`_cf_ottfb`) AND `_cf_edge` IN (0, 1)"
    if insight_id == "repeated_patterns":
        return "isNotNull(client_ip)"
    if insight_id == "impossible_distance":
        parts = [
            p
            for p in prewhere.split(" AND ")
            if p not in ("custom_fields['tcp_rtt'] != ''", "custom_fields['lat'] != ''", "custom_fields['lon'] != ''")
        ]
        return (
            " AND ".join(parts)
            .replace("custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')", "`_cf_edge` = 1")
            .replace(
                "(toFloat64OrNull(custom_fields['tcp_rtt']) AS _tcp_rtt) > 0 AND _tcp_rtt <= 100100",
                "`_cf_tcp_rtt` > 0 AND `_cf_tcp_rtt` <= 100100",
            )
            .replace(
                "toFloat64OrNull(custom_fields['lat']) BETWEEN -90 AND 90",
                "`_cf_lat` BETWEEN -90 AND 90",
            )
            .replace(
                "toFloat64OrNull(custom_fields['lon']) BETWEEN -180 AND 180",
                "`_cf_lon` BETWEEN -180 AND 180",
            )
        )
    return prewhere


def _row_filter_for_table(insight_id: str, row_filter: str, table: str) -> str:
    if not row_filter or table != REQUEST_FACTS_V2_TABLE:
        return row_filter
    if insight_id == "shield_path_degradation":
        return row_filter.replace(_SHIELD_IN_WINDOW, _shield_in_window_sql(table)).replace(
            "custom_fields['ottfb'] != ''", "isNotNull(`_cf_ottfb`)"
        )
    if insight_id == "stale_browser_version":
        return row_filter.replace(_STALE_CHROME_IN_WINDOW, _stale_chrome_in_window_sql(table))
    return row_filter


def _detection_sql_for_table(insight_id: str, body_sql: str, table: str) -> str:
    if table != REQUEST_FACTS_V2_TABLE:
        return body_sql
    if insight_id == "ddos_detection_events":
        return body_sql.replace("ddos_detected IN ('1', 'true', 'True', 'TRUE')", "ddos_detected = 1")
    if insight_id == "shield_path_degradation":
        return body_sql.replace(
            "toFloat64OrNull(custom_fields['ottfb']) AS ottfb FROM request_facts "
            "PREWHERE __SHIELD_PREWHERE__ AND custom_fields['edge'] IN ('0', 'false', 'False', 'FALSE') "
            "AND custom_fields['prid'] != '' AND custom_fields['ottfb'] != '' "
            "WHERE __SHIELD_FENCE__toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL",
            f"toFloat64(`_cf_ottfb`) AS ottfb FROM {table} "
            "PREWHERE __SHIELD_PREWHERE__ AND `_cf_edge` = 0 "
            "AND custom_fields['prid'] != '' AND isNotNull(`_cf_ottfb`) "
            "WHERE __SHIELD_FENCE__isNotNull(`_cf_ottfb`)",
        )
    return body_sql


_HIT, _CACHEABLE = ch_ratio_predicates("hit_ratio", "cache")
_PASS = ch_outcome_in("cache", "pass")
_P95 = "quantileTDigestIf(0.95)"
COMPRESSION_SCAN_MAX_ROWS = 1_000_000


def compression_snapshot_sql(scope: str, *, sample_clause: str = "", table: str | None = None) -> str:
    """Derive coverage and rates from one bounded fact stream, without sampled proof."""
    target = request_facts_read_table() if table is None else table
    encoding_captured = (
        "toString(`_cf__fla_encoding_captured_v1`)"
        if target == REQUEST_FACTS_V2_TABLE
        else "custom_fields['_fla_encoding_captured_v1']"
    )
    eligible = "status = 200 AND resp_bytes >= 1024 AND url != '' AND match(url, {compress_regex:String})"
    uncompressed = "NOT multiSearchAnyCaseInsensitive(encoding, ['gzip', 'br', 'zstd', 'deflate'])"
    return (
        "/* insight:compression_snapshot */ SELECT "
        "proof, url, scanned, missing_encoding, invalid_values, "
        "(invalid_prob OR NOT isFinite(w_total) OR NOT isFinite(b_total)) AS invalid_sampling, "
        "min_sample_prob, w_total, b_total, "
        "w_uncompressed / nullIf(w_total, 0) AS w_rate, "
        "b_uncompressed / nullIf(b_total, 0) AS b_rate "
        "FROM (SELECT "
        "GROUPING(url) AS proof, url, count() AS scanned, "
        "countIf(encoding_captured != '1') AS missing_encoding, "
        "countIf(isNull(status) OR status <= 0 OR isNull(resp_bytes) OR resp_bytes < 0) AS invalid_values, "
        "countIf(NOT isFinite(1.0 / sample_prob)) > 0 AS invalid_prob, "
        "if(count() > 0, min(sample_prob), 1.0) AS min_sample_prob, "
        f"sumIf(1.0 / sample_prob, is_w AND {eligible}) AS w_total, "
        f"sumIf(1.0 / sample_prob, NOT is_w AND {eligible}) AS b_total, "
        f"sumIf(1.0 / sample_prob, is_w AND {eligible} AND {uncompressed}) AS w_uncompressed, "
        f"sumIf(1.0 / sample_prob, NOT is_w AND {eligible} AND {uncompressed}) AS b_uncompressed "
        "FROM (SELECT "
        "url, event_timestamp >= {window_start:DateTime64(3)} AS is_w, "
        f"{_column_expr('status', target)} AS status, {_column_expr('resp_bytes', target)} AS resp_bytes, "
        "custom_fields['resp_header_content_encoding'] AS encoding, "
        f"{encoding_captured} AS encoding_captured, "
        f"assumeNotNull(1.0 / ({_sample_weight_sql(target)})) AS sample_prob "
        f"FROM {target} PREWHERE {scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        "AND event_timestamp < {window_end:DateTime64(3)}"
        f"{sample_clause} "
        f"LIMIT {COMPRESSION_SCAN_MAX_ROWS + 1}) GROUP BY GROUPING SETS ((url), ())) "
        "WHERE proof = 1 OR (w_total >= 10 AND b_total >= 50 AND b_rate <= 0.20 "
        "AND w_rate >= 0.50 AND w_rate >= b_rate + 0.30) "
        "ORDER BY proof DESC, w_rate - b_rate DESC, url LIMIT 16"
    )


@dataclass(frozen=True)
class Detection:
    """One detection: the base columns it reads, a row-level prefilter, and the SQL after the ``base`` CTE."""

    columns: tuple[str, ...]
    sql: str
    row_filter: str = ""
    window_only: bool = False
    # Must name only real request_facts columns and never the moving time bounds: ClickHouse's
    # query condition cache keys on this exact text, so later evaluations skip non-matching granules.
    prewhere: str = ""
    baseline_sampled: bool = False
    window_sampled: bool = False


def baseline_sample_stride(baseline_hours: float) -> int:
    """Granule-skipping 5-minute time-block stride for raw-fact baseline portions (>= 24h)."""
    if baseline_hours >= 480:
        return 48
    if baseline_hours >= 336:
        return 24
    if baseline_hours >= 168:
        return 8
    if baseline_hours >= 48:
        return 6
    if baseline_hours >= 24:
        return 4
    return 1


def window_sample_stride(window_hours: float) -> int:
    """Granule-skipping 5-minute time-block stride for raw-fact window portions (>= 24h)."""
    if window_hours >= 480:
        return 40
    if window_hours >= 336:
        return 24
    if window_hours >= 168:
        return 12
    if window_hours >= 48:
        return 6
    if window_hours >= 24:
        return 4
    return 1


_to_utc_epoch_s = to_utc_epoch_s


INSIGHTS_BASELINE_MAX_ROWS = 8_000_000
UNCOVERED_WINDOW_EXACT_MAX_ROWS = 1_500_000
_INSIGHTS_MIN_SLICE_ROWS = 50_000
_INSIGHTS_MIN_SLICE_S = 60
BaselineSamplePlan = tuple[Sequence[tuple[int, int]], float]


def _format_sample_weight_num(weight: float) -> str:
    if weight <= 1.0:
        return "1"
    if float(weight).is_integer():
        return str(int(weight))
    return f"{weight:.6f}".rstrip("0").rstrip(".")


def format_sample_weight_scale(weight: float) -> str:
    """Format a scalar baseline weight multiplier for SQL count scaling (empty when <= 1.0)."""
    return f" * {_format_sample_weight_num(weight)}" if weight > 1.0 else ""


def _uncovered_spans(
    start_ts: int,
    end_ts: int,
    exclude_span: tuple[datetime, datetime] | None,
    *,
    exclude_spans: Sequence[tuple[datetime, datetime]] | None = None,
) -> list[tuple[int, int]]:
    if end_ts <= start_ts:
        return []
    raw_excludes: list[tuple[datetime, datetime]] = []
    if exclude_spans:
        raw_excludes.extend(exclude_spans)
    elif exclude_span is not None:
        raw_excludes.append(exclude_span)
    if not raw_excludes:
        return [(start_ts, end_ts)]
    clipped = sorted(
        (max(start_ts, _to_utc_epoch_s(s)), min(end_ts, _to_utc_epoch_s(e)))
        for s, e in raw_excludes
        if _to_utc_epoch_s(s) < _to_utc_epoch_s(e)
    )
    merged: list[tuple[int, int]] = []
    for lo, hi in clipped:
        if lo >= hi:
            continue
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    if not merged:
        return [(start_ts, end_ts)]
    spans: list[tuple[int, int]] = []
    cursor = start_ts
    for lo, hi in merged:
        if lo > cursor:
            spans.append((cursor, lo))
        cursor = max(cursor, hi)
    if cursor < end_ts:
        spans.append((cursor, end_ts))
    return spans


def trailing_subwindow_seconds(
    span_s: int,
    est_window_rows: float | None,
    *,
    min_seconds: int = 1200,
) -> int | None:
    """Return bounded trailing sub-window length when ``est_window_rows`` exceeds scan budget."""
    if span_s <= 0 or est_window_rows is None or est_window_rows <= INSIGHTS_BASELINE_MAX_ROWS:
        return None
    sub_s = max(min_seconds, int(span_s * INSIGHTS_BASELINE_MAX_ROWS / est_window_rows))
    return sub_s if 0 < sub_s < span_s else None


def beaconing_trailing_subwindow_s(
    span_s: int,
    row_sample_stride: int,
    est_window_rows: float | None,
) -> int | None:
    """Return bounded trailing sub-window length for sampled beaconing scans."""
    stride = max(1, row_sample_stride)
    if stride <= 1 or span_s <= 0:
        return None
    # Prune granules via the event_timestamp PK before cityHash64 runs row-by-row;
    # keep at least 1/6 of the window (>= 1h) so fast/medium beacons (<= ~18m on 24h) keep >= 13 hits.
    sub_s = max(3600, span_s // min(stride, 6))
    if est_window_rows is not None and est_window_rows > INSIGHTS_BASELINE_MAX_ROWS:
        sub_s = min(sub_s, max(600, int(span_s * INSIGHTS_BASELINE_MAX_ROWS / est_window_rows)))
    return sub_s if 0 < sub_s < span_s else None


def _pk_range_windows(
    start_ts: int,
    end_ts: int,
    stride: int,
    *,
    max_windows: int = 16,
) -> list[tuple[int, int]]:
    """Split ``[start_ts, end_ts)`` into monotonic PK range slices covering ``~1 / stride`` of the span."""
    span_s = end_ts - start_ts
    if stride <= 1 or span_s <= 0 or max_windows <= 0:
        return []
    if span_s <= stride:
        return [(start_ts, min(end_ts, start_ts + 1))]
    target_sampled_s = max(1, span_s // stride)
    n_windows = (
        min(max_windows, max(1, span_s // 14400), max(1, target_sampled_s // 120)) if target_sampled_s >= 120 else 1
    )
    step_s = span_s // n_windows
    win_s = max(1, target_sampled_s // n_windows)
    windows: list[tuple[int, int]] = []
    for i in range(n_windows):
        slot_lo = start_ts + i * step_s
        slot_hi = end_ts if i == n_windows - 1 else start_ts + (i + 1) * step_s
        slot_dur = slot_hi - slot_lo
        w_dur = min(win_s, slot_dur)
        if w_dur <= 0:
            continue
        slack = slot_dur - w_dur
        # Pin the final slice to end_ts so sampled windows always include the live trailing edge.
        offset = slack if i == n_windows - 1 else (((i * 13) % 24) * slack // 24) if slack > 0 else 0
        windows.append((slot_lo + offset, slot_lo + offset + w_dur))
    return windows


def _est_rows(segments: Sequence[tuple[int, int, float]], lo: int, hi: int) -> float:
    total = 0.0
    for seg_lo, seg_hi, seg_rows in segments:
        if seg_hi <= lo:
            continue
        if seg_lo >= hi:
            break
        ov = min(hi, seg_hi) - max(lo, seg_lo)
        if ov > 0:
            total += seg_rows * (ov / float(seg_hi - seg_lo))
    return total


def _density_windows_for_span(
    lo: int,
    hi: int,
    segments: list[tuple[int, int, float]],
    k_strata: int,
    span_budget: float,
) -> list[tuple[int, int]]:
    if not segments or k_strata <= 0 or hi <= lo:
        return []
    cum: list[float] = [0.0]
    for _, _, seg_rows in segments:
        cum.append(cum[-1] + seg_rows)
    c_span = cum[-1]
    if c_span <= 0.0:
        return []

    def _inv_cdf(mass: float) -> float:
        if mass <= 0.0:
            return float(segments[0][0])
        if mass >= c_span:
            return float(segments[-1][1])
        idx = bisect_right(cum, mass) - 1
        idx = max(0, min(idx, len(segments) - 1))
        seg_lo, seg_hi, seg_rows = segments[idx]
        frac = (mass - cum[idx]) / seg_rows
        return float(seg_lo) + (seg_hi - seg_lo) * frac

    stratum_mass = c_span / float(k_strata)
    slice_mass = min(stratum_mass, span_budget / float(k_strata))
    windows: list[tuple[int, int]] = []
    prev_s_hi = lo
    for i in range(k_strata):
        m_lo = i * stratum_mass
        m_hi = c_span if i == k_strata - 1 else (i + 1) * stratum_mass
        s_lo = max(prev_s_hi, lo if i == 0 else max(lo, int(math.floor(_inv_cdf(m_lo)))))
        s_hi = hi if i == k_strata - 1 else min(hi, int(math.ceil(_inv_cdf(m_hi))))
        if s_hi <= s_lo:
            continue
        slack_m = max(0.0, (m_hi - m_lo) - slice_mass)
        offset_m = (((i * 13) % 24) / 24.0) * slack_m
        w_m_lo = m_lo + offset_m
        w_m_hi = min(m_hi, w_m_lo + slice_mass)
        w_lo = int(math.floor(_inv_cdf(w_m_lo)))
        w_hi = int(math.ceil(_inv_cdf(w_m_hi)))
        w_lo = max(s_lo, min(w_lo, s_hi - 1))
        w_hi = min(s_hi, max(w_hi, w_lo + 1))
        min_dur = min(_INSIGHTS_MIN_SLICE_S, s_hi - s_lo)
        if w_hi - w_lo < min_dur:
            w_hi = min(s_hi, w_lo + min_dur)
            w_lo = max(s_lo, w_hi - min_dur)
        if windows and w_lo <= windows[-1][1]:
            windows[-1] = (windows[-1][0], max(windows[-1][1], w_hi))
        else:
            windows.append((w_lo, w_hi))
        prev_s_hi = s_hi
    return windows


def _fallback_windows_for_spans(spans: Sequence[tuple[int, int]], stride: int) -> tuple[list[tuple[int, int]], float]:
    if not spans or stride <= 1:
        return [], 1.0 if stride <= 1 else float(stride)
    if len(spans) == 1:
        lo, hi = spans[0]
        return _pk_range_windows(lo, hi, stride), float(stride)
    total_s = sum(max(0, hi - lo) for lo, hi in spans)
    if total_s <= 0:
        return [], float(stride)
    cap = 16
    alloc = [1] * len(spans)
    remaining = cap - len(spans)
    if remaining >= 0:
        while remaining > 0:
            best = max(range(len(spans)), key=lambda idx: (spans[idx][1] - spans[idx][0]) / float(alloc[idx]))
            alloc[best] += 1
            remaining -= 1
    else:
        alloc = [1 if idx < cap else 0 for idx in range(len(spans))]
    windows: list[tuple[int, int]] = []
    for (lo, hi), max_w in zip(spans, alloc, strict=True):
        if hi > lo and max_w > 0:
            windows.extend(_pk_range_windows(lo, hi, stride, max_windows=max_w))
    return windows, float(stride)


def _density_windows_for_spans(
    spans: Sequence[tuple[int, int]],
    stride: int,
    *,
    hour_counts: Mapping[int, int] | None,
    max_rows: int | None = None,
) -> tuple[list[tuple[int, int]], float]:
    valid_spans = [(lo, hi) for lo, hi in spans if hi > lo]
    if stride <= 1:
        return [], 1.0
    if not valid_spans or hour_counts is None:
        return _fallback_windows_for_spans(valid_spans, stride)

    per_span: list[tuple[int, int, float, int, list[tuple[int, int, float]]]] = []
    all_segments: list[tuple[int, int, float]] = []
    c_total = 0.0
    total_active_hours = 0
    for lo, hi in valid_spans:
        first_h = (lo // 3600) * 3600
        last_h = ((hi - 1) // 3600) * 3600
        segs: list[tuple[int, int, float]] = []
        c_span = 0.0
        active_h = 0
        for h in range(first_h, last_h + 1, 3600):
            if h not in hour_counts:
                return _fallback_windows_for_spans(valid_spans, stride)
            raw_c = hour_counts[h]
            if raw_c < 0:
                return _fallback_windows_for_spans(valid_spans, stride)
            seg_lo = max(lo, h)
            seg_hi = min(hi, h + 3600)
            if seg_hi <= seg_lo:
                continue
            seg_rows = float(raw_c) * ((seg_hi - seg_lo) / 3600.0)
            if seg_rows > 0.0:
                segs.append((seg_lo, seg_hi, seg_rows))
                all_segments.append((seg_lo, seg_hi, seg_rows))
                c_span += seg_rows
                active_h += 1
        if c_span > 0.0:
            per_span.append((lo, hi, c_span, active_h, segs))
            c_total += c_span
            total_active_hours += active_h

    if c_total <= 0.0 or not per_span:
        return _fallback_windows_for_spans(valid_spans, stride)

    target_rows = c_total / float(stride)
    budget = min(float(max_rows), target_rows) if max_rows is not None and max_rows > 0 else target_rows
    if budget >= c_total:
        return list(valid_spans), 1.0

    k_total = min(16, max(1, total_active_hours), max(1, int(budget // _INSIGHTS_MIN_SLICE_ROWS)))
    windows: list[tuple[int, int]] = []
    if len(per_span) == 1:
        lo, hi, _, _, segs = per_span[0]
        windows = _density_windows_for_span(lo, hi, segs, k_total, budget)
    elif k_total < len(per_span):
        lo, hi, c_span, _, segs = max(per_span, key=lambda sp: sp[2])
        windows = _density_windows_for_span(lo, hi, segs, k_total, min(c_span, budget))
    else:
        alloc = [1] * len(per_span)
        remaining = k_total - len(per_span)
        while remaining > 0:
            candidates = [idx for idx, sp in enumerate(per_span) if alloc[idx] < sp[3]]
            if not candidates:
                break
            best = max(candidates, key=lambda idx: per_span[idx][2] / float(alloc[idx]))
            alloc[best] += 1
            remaining -= 1
        for (lo, hi, c_span, _, segs), k_span in zip(per_span, alloc, strict=True):
            span_budget = min(c_span, budget * (c_span / c_total))
            windows.extend(_density_windows_for_span(lo, hi, segs, k_span, span_budget))

    if not windows:
        return _fallback_windows_for_spans(valid_spans, stride)
    sampled_est_rows = sum(_est_rows(all_segments, w_lo, w_hi) for w_lo, w_hi in windows)
    if sampled_est_rows <= 0.0:
        return _fallback_windows_for_spans(valid_spans, stride)
    effective_weight = max(1.0, c_total / sampled_est_rows)
    return windows, effective_weight


def density_pk_range_windows(
    start_ts: int,
    end_ts: int,
    stride: int,
    *,
    hour_counts: Mapping[int, int] | None,
    max_rows: int | None = None,
) -> tuple[list[tuple[int, int]], float]:
    """Equal-row-mass stratified PK windows and Horvitz-Thompson weight for ``[start_ts, end_ts)``."""
    return _density_windows_for_spans([(start_ts, end_ts)], stride, hour_counts=hour_counts, max_rows=max_rows)


def build_baseline_sample_plan(
    baseline_start: datetime,
    window_start: datetime,
    stride: int,
    *,
    hour_counts: Mapping[int, int] | None,
    rollup_span: tuple[datetime, datetime] | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    max_rows: int | None = INSIGHTS_BASELINE_MAX_ROWS,
) -> BaselineSamplePlan:
    """Compute one immutable baseline ``(windows, effective_weight)`` over uncovered raw sub-spans."""
    if stride <= 1:
        return (), 1.0
    uncovered = _uncovered_spans(
        _to_utc_epoch_s(baseline_start),
        _to_utc_epoch_s(window_start),
        rollup_span,
        exclude_spans=rollup_spans,
    )
    if not uncovered:
        return (), 1.0
    windows, weight = _density_windows_for_spans(uncovered, stride, hour_counts=hour_counts, max_rows=max_rows)
    return tuple(windows), weight


_pk_range_or_expr = pk_range_or_expr


def build_pk_time_sample_clause(
    *,
    b_stride: int = 1,
    w_stride: int = 1,
    window_only: bool = False,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    rollup_span: tuple[datetime, datetime] | None = None,
    rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    window_rollup_span: tuple[datetime, datetime] | None = None,
    window_rollup_spans: Sequence[tuple[datetime, datetime]] | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    """Build a granule-skipping PK time-sample PREWHERE suffix (falling back to modulo when bounds are omitted)."""
    use_b_plan = baseline_sample_plan is not None and not window_only
    b_eff = 1 if (window_only or use_b_plan) else b_stride
    b_plan_windows = list(baseline_sample_plan[0]) if (use_b_plan and baseline_sample_plan is not None) else []
    b_plan_active = bool(use_b_plan and b_plan_windows)
    b_active = b_plan_active or b_eff > 1
    has_b_rollup = rollup_span is not None or bool(rollup_spans)
    has_w_rollup = window_rollup_span is not None or bool(window_rollup_spans)
    w_active = w_stride > 1 or has_w_rollup
    if not b_active and not w_active:
        if use_b_plan and not b_plan_windows and has_b_rollup:
            return " AND event_timestamp >= {window_start:DateTime64(3)}"
        return ""
    have_bounds = (not w_active or (window_start is not None and window_end is not None)) and (
        b_eff <= 1 or (baseline_start is not None and window_start is not None)
    )
    if not have_bounds:
        if w_stride > 1 and b_eff > 1:
            return (
                f" AND ((event_timestamp >= {{window_start:DateTime64(3)}} AND intDiv(toUnixTimestamp(event_timestamp), 300) % {w_stride} = 0)"
                f" OR (event_timestamp < {{window_start:DateTime64(3)}} AND intDiv(toUnixTimestamp(event_timestamp), 300) % {b_eff} = 0))"
            )
        if w_stride > 1 and window_only:
            return f" AND intDiv(toUnixTimestamp(event_timestamp), 300) % {w_stride} = 0"
        if w_stride > 1:
            return f" AND (event_timestamp < {{window_start:DateTime64(3)}} OR intDiv(toUnixTimestamp(event_timestamp), 300) % {w_stride} = 0)"
        return f" AND (event_timestamp >= {{window_start:DateTime64(3)}} OR intDiv(toUnixTimestamp(event_timestamp), 300) % {b_eff} = 0)"

    w_windows: list[tuple[int, int]] = []
    if w_active:
        if window_start is None or window_end is None:
            raise ValueError("window_start and window_end are required when window sampling is active")
        w_ts = _to_utc_epoch_s(window_start)
        e_ts = _to_utc_epoch_s(window_end)
        for lo, hi in _uncovered_spans(w_ts, e_ts, window_rollup_span, exclude_spans=window_rollup_spans):
            if w_stride > 1:
                w_windows.extend(_pk_range_windows(lo, hi, w_stride))
            else:
                w_windows.append((lo, hi))

    b_windows: list[tuple[int, int]] = []
    if b_plan_active:
        b_windows = b_plan_windows
    elif b_eff > 1:
        if baseline_start is None or window_start is None:
            raise ValueError("baseline_start and window_start are required when baseline sampling is active")
        b_ts = _to_utc_epoch_s(baseline_start)
        w_ts = _to_utc_epoch_s(window_start)
        for lo, hi in _uncovered_spans(b_ts, w_ts, rollup_span, exclude_spans=rollup_spans):
            b_windows.extend(_pk_range_windows(lo, hi, b_eff))

    if w_active and b_active:
        combined = b_windows + w_windows
        return f" AND {_pk_range_or_expr(combined)}" if combined else ""
    if w_active and window_only:
        return f" AND {_pk_range_or_expr(w_windows)}" if w_windows else ""
    if w_active:
        if baseline_start is not None and window_start is not None:
            b_uncovered = _uncovered_spans(
                _to_utc_epoch_s(baseline_start),
                _to_utc_epoch_s(window_start),
                rollup_span,
                exclude_spans=rollup_spans,
            )
            combined = b_uncovered + w_windows
            return f" AND {_pk_range_or_expr(combined)}" if combined else ""
        if w_windows:
            return f" AND (event_timestamp < {{window_start:DateTime64(3)}} OR {_pk_range_or_expr(w_windows)})"
        return " AND event_timestamp < {window_start:DateTime64(3)}" if has_w_rollup else ""
    if b_windows:
        if window_start is not None and window_end is not None:
            w_uncovered = _uncovered_spans(
                _to_utc_epoch_s(window_start),
                _to_utc_epoch_s(window_end),
                window_rollup_span,
                exclude_spans=window_rollup_spans,
            )
            combined = b_windows + w_uncovered
            return f" AND {_pk_range_or_expr(combined)}" if combined else ""
        return f" AND (event_timestamp >= {{window_start:DateTime64(3)}} OR {_pk_range_or_expr(b_windows)})"
    return " AND event_timestamp >= {window_start:DateTime64(3)}" if has_b_rollup else ""


_PROBE_SUBSTRINGS_SQL = "[" + ", ".join(clickhouse_string_literal(p) for p in NEW_PROBES) + "]"
_PROBE_PREWHERE = f"multiSearchAnyCaseInsensitive(url, {_PROBE_SUBSTRINGS_SQL})"
_URL_IS_PROBE_PREWHERE = "url_is_probe = 1"
_LOW_AND_SLOW_CANDIDATE_LIMIT = 2000


@dataclass(frozen=True)
class _BaseGroupQuerySpec:
    select_cols: str
    group_by: str
    where: str = ""
    having: str = ""
    order_by: str = ""
    limit: int | None = None
    from_table: str = "base"

    def build_sql(self) -> str:
        where_clause = f" WHERE {self.where}" if self.where else ""
        having_clause = f"\n    HAVING {self.having}" if self.having else ""
        order_clause = f"\n    ORDER BY {self.order_by}" if self.order_by else ""
        limit_clause = f" LIMIT {self.limit}" if self.limit is not None else ""
        return (
            f"\n    SELECT {self.select_cols}\n"
            f"    FROM {self.from_table}{where_clause} GROUP BY {self.group_by}"
            f"{having_clause}{order_clause}{limit_clause}\n    "
        )


def _base_group_sql(
    select_cols: str,
    group_by: str,
    *,
    where: str = "",
    having: str = "",
    order_by: str = "",
    limit: int | None = 15,
    from_table: str = "base",
) -> str:
    return _BaseGroupQuerySpec(select_cols, group_by, where, having, order_by, limit, from_table).build_sql()


def _share_spike(
    column: str,
    share_floor: str,
    *,
    extra_row: str = "",
    min_w_cnt: int = 0,
    multiplier: int = 3,
    delta: str = "0.10",
    limit: int = 10,
    w_first: bool = False,
) -> str:
    """Window traffic share of one value that spiked versus its baseline share."""
    sel_cols = ", ".join(f"g.{c.strip()}" for c in column.split(","))
    totals_cols = "g.w_total, g.b_total" if w_first else "g.b_total, g.w_total"
    cnt_clause = f" AND g.w_cnt >= {min_w_cnt}" if min_w_cnt else ""
    extra_pred = f" AND ({extra_row.removeprefix('WHERE ').strip()})" if extra_row.strip() else ""
    return f""" , grp AS (SELECT {column}, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt,
        sum(countIf(is_w)) OVER () AS w_total, sum(countIf(is_b)) OVER () AS b_total FROM base GROUP BY {column})
    SELECT {sel_cols}, g.w_cnt, g.b_cnt, {totals_cols} FROM grp g
    WHERE g.w_total > 0{extra_pred}{cnt_clause} AND g.w_cnt * 1.0 / g.w_total >= {share_floor}
      AND (g.b_total = 0 OR g.w_cnt * 1.0 / g.w_total >= g.b_cnt * 1.0 / nullIf(g.b_total, 0) * {multiplier} + {delta})
    ORDER BY g.w_cnt DESC LIMIT {limit} """


def _p95_regression(
    select_col: str,
    *,
    group_by: str | None = None,
    min_w: int = 20,
    min_b: int = 50,
    ratio: float = 1.5,
    min_delta_ms: int = 100,
    extra_select: str = "",
) -> str:
    grp = group_by or select_col
    key_expr = f"({grp})" if "," in grp else grp
    return _base_group_sql(
        f"{select_col}, {_P95}(elapsed, is_w) / 1000.0 AS w_p95, {_P95}(elapsed, is_b) / 1000.0 AS b_p95, "
        f"countIf(is_w) AS w_total, countIf(is_b) AS b_total{extra_select}",
        grp,
        where=f"{key_expr} IN (SELECT {grp} FROM base WHERE is_w GROUP BY {grp} HAVING count() >= {min_w})",
        having=f"w_total >= {min_w} AND b_total >= {min_b} AND w_p95 >= b_p95 * {ratio} AND w_p95 - b_p95 >= {min_delta_ms}",
        order_by="(w_p95 / nullIf(b_p95, 0)) DESC",
        limit=15,
    )


def _new_traffic(select_col: str, min_w: int, *, where: str = "", group_by: str | None = None) -> str:
    return _base_group_sql(
        f"{select_col}, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt",
        group_by or select_col,
        where=where,
        having=f"w_cnt >= {min_w} AND b_cnt = 0",
        order_by="w_cnt DESC",
        limit=20,
    )


def _error_spike(
    select_col: str,
    *,
    group_by: str | None = None,
    status_min: int = 500,
    min_w: int = 3,
    min_rate: str = "0.05",
    min_b: int = 10,
    multiplier: int = 2,
    pre_filtered: bool = False,
    scale_window: bool = False,
) -> str:
    grp = group_by or select_col
    key_expr = f"({grp})" if "," in grp else grp
    w_scale = "__W_SCALE__" if scale_window else ""
    where = (
        ""
        if pre_filtered
        else (
            f"{key_expr} IN (SELECT {grp} FROM base WHERE is_w "
            f"GROUP BY {grp} HAVING count() >= {min_w} AND countIf(status >= {status_min}) >= 1)"
        )
    )
    return _base_group_sql(
        f"{select_col}, countIf(is_w AND status >= {status_min}) * 1.0 / nullIf(countIf(is_w), 0) AS w_rate, "
        f"countIf(is_b AND status >= {status_min}) * 1.0 / nullIf(countIf(is_b), 0) AS b_rate, "
        f"countIf(is_w AND status >= {status_min}){w_scale} AS w_errors, countIf(is_w){w_scale} AS w_total, countIf(is_b) AS b_total",
        grp,
        where=where,
        having=f"w_total >= {min_w} AND w_rate >= {min_rate} AND (b_total < {min_b} OR w_rate >= b_rate * {multiplier} + 0.05)",
        order_by="(w_rate - coalesce(b_rate, 0)) DESC",
        limit=15,
    )


def _rate_regression(
    cond: str,
    *,
    denom_cond: str = "",
    having: str = "w_total >= 10 AND b_total >= 50 AND b_rate <= 0.20 AND w_rate >= 0.50 AND w_rate >= b_rate + 0.30",
    order_by: str = "(w_rate - coalesce(b_rate, 0)) DESC",
    from_table: str = "base",
) -> str:
    w_denom = f"is_w AND {denom_cond}" if denom_cond else "is_w"
    b_denom = f"is_b AND {denom_cond}" if denom_cond else "is_b"
    return _base_group_sql(
        f"url, countIf(is_w AND {cond}) * 1.0 / nullIf(countIf({w_denom}), 0) AS w_rate, "
        f"countIf(is_b AND {cond}) * 1.0 / nullIf(countIf({b_denom}), 0) AS b_rate, "
        f"countIf({w_denom}) AS w_total, countIf({b_denom}) AS b_total",
        "url",
        where="url IN (SELECT url FROM base WHERE is_w GROUP BY url HAVING count() >= 5)"
        if from_table == "base"
        else "",
        having=having,
        order_by=order_by,
        limit=15,
        from_table=from_table,
    )


def _fingerprint_spread(column: str, *, with_ratio: bool) -> str:
    """Distinct client IPs per fingerprint in the window versus the baseline's hourly rate."""
    ratio = (
        ", w_ips * 1.0 / greatest(b_ips / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64}, 1) AS ip_ratio"
        if with_ratio
        else ""
    )
    return f""" , win AS (SELECT {column}, uniqExactIf(ip, is_w) AS w_ips, countIf(is_w) AS w_reqs, uniqExactIf(ip, is_b) AS b_ips
        FROM base WHERE {column} != '' AND {column} IN (SELECT {column} FROM base WHERE is_w AND {column} != '' GROUP BY {column} HAVING uniqExact(ip) >= 5)
        GROUP BY {column} HAVING w_ips >= 5)
    SELECT {column}, w_ips, w_reqs, b_ips{ratio} FROM win
    WHERE w_ips > b_ips / greatest({{baseline_hours:Float64}}, 1.0) * {{window_hours:Float64}} * 3
    ORDER BY w_ips * 1.0 / greatest(b_ips / greatest({{baseline_hours:Float64}}, 1.0) * {{window_hours:Float64}}, 1) DESC LIMIT 10 """


def _per_ip_outlier(column: str, window_floor: int, extra_having: str, order: str, aliases: tuple[str, str]) -> str:
    """Per-IP window maximum against that IP's own baseline p95 (request size, connection reuse)."""
    peak, mean = aliases
    return f""" , agg AS (SELECT ip, maxIf({column}, is_w) AS {peak}, avgIf({column}, is_w) AS {mean}, countIf(is_w)__W_SCALE__ AS w_total,
            quantileTDigestIf(0.95)({column}, is_b) AS b_p95, countIf(is_b)__B_SCALE__ AS b_total
        FROM base __CAND_FILTER__
        GROUP BY ip HAVING w_total >= {window_floor} AND b_total > 0{extra_having})
    SELECT w.ip, w.{peak}, w.{mean}, w.w_total, w.b_p95 FROM agg w
    WHERE w.w_total >= {window_floor} AND w.{peak} > w.b_p95 * 3{order} """


_CITY_LABEL = "concat(city, ', ', region, ', ', country) AS label, city, region, country"

# Each gap's last occurrence has its full frequency. Negating the gap breaks ties in favour of shorter intervals.
_BEACON_MODE = (
    "arrayReduce('argMax', gaps_arr, arrayMap((gap, n) -> tuple(n, -gap), gaps_arr, arrayEnumerateUniq(gaps_arr)))"
)


def _beaconing(entity: str, diversity: str) -> str:
    """Regular-cadence (beaconing) detection per ``entity``: gap statistics over distinct active seconds."""
    return f""" , cand AS (SELECT {entity} FROM base GROUP BY {entity}
            HAVING count() >= 13 AND (max(sec) - min(sec)) >= 12 AND (count() * 1.0 / nullIf(max(sec) - min(sec), 0)) < 2.0),
    meta AS (SELECT {entity}, {diversity} AS diversity, count() AS n_events, (max(sec) - min(sec)) AS span_s,
            arraySlice(arrayDifference(arraySort(groupUniqArray(sec))), 2) AS gaps_arr
        FROM base WHERE {entity} IN (SELECT {entity} FROM cand)
        GROUP BY {entity} HAVING n_events >= 13 AND length(gaps_arr) >= 12 AND (n_events * 1.0 / nullIf(span_s, 0)) < 2.0),
    agg AS (SELECT {entity}, diversity, n_events, span_s,
            length(gaps_arr) AS n_gaps, arrayAvg(gaps_arr) AS mean_gap,
            arrayReduce('varSamp', gaps_arr) AS var_gap, arrayReduce('stddevSamp', gaps_arr) AS sd_gap,
            {_BEACON_MODE} AS mode_gap,
            arrayAvg(x -> if(abs(x - mode_gap) <= 1, 1.0, 0.0), gaps_arr) AS modal_frac
        FROM meta)
    SELECT a.{entity}, a.n_gaps, a.n_events, round(a.mean_gap, 2) AS avg_interval, round(a.sd_gap, 2) AS stddev_interval,
           round(sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0), 3) AS cv_corr,
           round(a.modal_frac, 3) AS modal_frac, a.diversity, a.span_s, a.mode_gap
    FROM agg a
    WHERE a.n_gaps >= 12 AND (a.n_events * 1.0 / nullIf(a.span_s, 0)) < 2.0
      AND ((a.mean_gap >= 5 AND sqrt(greatest(a.var_gap - 1.0 / 12.0, 0)) / nullIf(a.mean_gap, 0) < 0.3 AND a.modal_frac >= 0.6)
        OR (a.mean_gap >= 1 AND a.mean_gap < 5 AND a.modal_frac >= 0.85))
    ORDER BY a.modal_frac DESC, a.n_gaps DESC LIMIT 15 """


def repeated_patterns_fp(fingerprint_column: str) -> Detection:
    """Beaconing keyed on the TLS fingerprint (catches IP-rotating scripts that keep one TLS stack)."""
    if fingerprint_column not in ("ja4", "ja3"):
        raise ValueError("fingerprint column must be ja4 or ja3")
    return Detection(
        ("sec", "ip", "ua", fingerprint_column),
        _beaconing(fingerprint_column, "uniqExact(ip)"),
        row_filter=f"{fingerprint_column} != '' AND NOT (ua != '' AND match(ua, {{bot_ua_regex:String}}))",
        window_only=True,
    )


POP_CODE = re.compile(r"[A-Za-z0-9]{2,8}")


def impossible_distance(
    pop_coordinates: dict[str, tuple[float, float]], fingerprint_column: str, edge_only: bool
) -> Detection:
    """Fingerprints whose client sits farther from the serving POP than the measured RTT physically allows."""
    if fingerprint_column not in ("ja4", "ja3"):
        raise ValueError("fingerprint column must be ja4 or ja3")
    codes: list[str] = []
    valid_codes: list[str] = []
    lats: list[str] = []
    lons: list[str] = []
    for code, (lat, lon) in sorted(pop_coordinates.items()):
        if not POP_CODE.fullmatch(code):
            raise ValueError("invalid POP code")
        lat_f = float(lat)
        quoted = f"'{code}'"
        codes.append(quoted)
        if lat_f <= 90.0:
            valid_codes.append(quoted)
        lats.append(repr(lat_f))
        lons.append(repr(float(lon)))
    keys_sql = ", ".join(codes)
    valid_keys_sql = ", ".join(valid_codes)
    lats_sql = ", ".join(lats)
    lons_sql = ", ".join(lons)
    pop_prewhere = f"custom_fields['pop'] IN ({valid_keys_sql})" if valid_codes else "0 = 1"
    edge = " AND edge IN ('1', 'true', 'True', 'TRUE')" if edge_only else ""
    prewhere_parts: list[str] = []
    if edge_only:
        prewhere_parts.append("custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')")
    prewhere_parts.extend(
        [
            f"custom_fields['{fingerprint_column}'] != ''",
            pop_prewhere,
            "custom_fields['tcp_rtt'] != ''",
            "custom_fields['lat'] != ''",
            "custom_fields['lon'] != ''",
            "(toFloat64OrNull(custom_fields['tcp_rtt']) AS _tcp_rtt) > 0 AND _tcp_rtt <= 100100",
            "toFloat64OrNull(custom_fields['lat']) BETWEEN -90 AND 90",
            "toFloat64OrNull(custom_fields['lon']) BETWEEN -180 AND 180",
        ]
    )
    columns: tuple[str, ...] = ("ip", "pop", "lat", "lon", "tcp_rtt", "country", "city", fingerprint_column)
    if edge_only:
        columns += ("edge",)
    sql = f""" , grouped AS (SELECT {fingerprint_column} AS fp, pop, lat, lon, tcp_rtt,
               count() AS _grp_w, any(ip) AS _ip, any(country) AS _country, any(city) AS _city
        FROM base
        GROUP BY fp, pop, lat, lon, tcp_rtt),
    with_pops AS (SELECT fp, _ip AS ip, pop, lat, lon,
               transform(pop, [{keys_sql}], [{lats_sql}], 999.0) AS pop_lat,
               transform(pop, [{keys_sql}], [{lons_sql}], 999.0) AS pop_lon,
               tcp_rtt, _country AS country, _city AS city,
               round((tcp_rtt / 2.0 / 1e6) * 200000 * 2, 1) AS max_km,
               _grp_w
        FROM grouped
        WHERE pop_lat <= 90.0),
    candidates AS (SELECT fp, ip, pop, lat, lon, pop_lat, pop_lon, tcp_rtt, country, city, max_km, _grp_w,
               pow(sin(radians(lat - pop_lat) / 2), 2)
                   + cos(radians(lat)) * cos(radians(pop_lat)) * pow(sin(radians(lon - pop_lon) / 2), 2) AS _h,
               greatest(max_km - 0.05, 0.0) / 6371.0 AS _min_rad
        FROM with_pops
        WHERE _min_rad < pi() AND _h > pow(sin(_min_rad / 2.0), 2)),
    flagged AS (SELECT fp, ip, pop, round(lat, 3) AS client_lat, round(lon, 3) AS client_lon,
               pop_lat, pop_lon, tcp_rtt, country, city,
               round(2 * 6371 * asin(sqrt(_h)), 1) AS distance_km,
               max_km,
               _grp_w
        FROM candidates)
    SELECT fp, sum(_grp_w)__W_SCALE__ AS hits, max(distance_km - max_km) AS worst_excess_km, max(distance_km) AS max_dist_km,
           min(max_km) AS min_allowed_km, any(pop) AS pop, any(ip) AS sample_ip, any(client_lat), any(client_lon),
           any(pop_lat), any(pop_lon), any(tcp_rtt), any(country), any(city)
    FROM flagged WHERE distance_km > max_km GROUP BY fp HAVING hits >= 2 ORDER BY worst_excess_km DESC LIMIT 15 """
    return Detection(
        columns,
        sql,
        row_filter=(
            "lat IS NOT NULL AND lon IS NOT NULL "
            "AND lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180 "
            f"AND tcp_rtt IS NOT NULL AND tcp_rtt > 0 AND tcp_rtt <= 100100 AND {fingerprint_column} != ''{edge}"
        ),
        window_only=True,
        prewhere=" AND ".join(prewhere_parts),
        window_sampled=True,
    )


_CRAWLER_TOKEN = "'([a-z0-9_.-]*(?:bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|other|preview)[a-z0-9_.-]*|headless[a-z0-9_.-]*|python-[a-z0-9_.-]+|go-http-client|curl|wget|scrapy|aiohttp|httpx|okhttp|axios)'"
_BOT_STEM_SUFFIX = "'(-searchbot|-assistbot|-externalagent|-extended|-user|searchbot|assistbot|externalagent|extended|crawler|spider|slurp|archiver|scraper|preview|other|bot).*$'"
_BOT_STEM = f"coalesce(nullIf(replaceRegexpOne(raw_tok, {_BOT_STEM_SUFFIX}, ''), ''), raw_tok)"
_CRAWLER_UA_NEEDLES = (
    "['bot', 'crawler', 'spider', 'slurp', 'archiver', 'scraper', 'externalagent', 'extended', "
    "'other', 'preview', 'headless', 'python-', 'go-http-client', 'curl', 'wget', 'scrapy', "
    "'aiohttp', 'httpx', 'okhttp', 'axios']"
)
_INLINE_SAMPLE_WEIGHT = clickhouse_sample_weight_sql()
_CRAWLER_WIN_SCOPE = " AND ".join(visible_fact_clauses("request"))
_STALE_CHROME_WIN_FILTER = (
    "custom_fields['ua'] != '' AND positionCaseInsensitive(custom_fields['ua'], 'chrome') > 0 "
    "AND NOT multiSearchAnyCaseInsensitive(custom_fields['ua'], ['bot', 'crawler', 'spider']) "
    r"AND (extract(custom_fields['ua'], 'Chrome/([0-9]+)\.') AS _chrome_ver) != '' "
    "AND toInt32OrZero(_chrome_ver) < 131"
)
_STALE_CHROME_IN_WINDOW = (
    r"chrome_version IN (SELECT extract(custom_fields['ua'], 'Chrome/([0-9]+)\.') FROM request_facts "
    f"PREWHERE {_CRAWLER_WIN_SCOPE} AND event_timestamp >= {{window_start:DateTime64(3)}} "
    f"AND event_timestamp < {{window_end:DateTime64(3)}}__W_SAMPLE__ WHERE {_STALE_CHROME_WIN_FILTER} "
    f"GROUP BY 1 HAVING sum({_INLINE_SAMPLE_WEIGHT})__W_SCALE__ >= 500)"
)
_SHIELD_PK_SCOPE, _SHIELD_BATCH_FENCE = split_visible_fact_clauses("request", table="request_facts")
_SHIELD_IN_WINDOW = (
    "(SELECT count() FROM (SELECT 1 FROM request_facts "
    f"PREWHERE {_SHIELD_PK_SCOPE} AND event_timestamp >= {{window_start:DateTime64(3)}} "
    "AND event_timestamp < {window_end:DateTime64(3)} "
    "AND custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE') "
    "AND custom_fields['rid'] != '' AND custom_fields['ottfb'] != '' "
    "AND toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL"
    + (f" WHERE {_SHIELD_BATCH_FENCE}" if _SHIELD_BATCH_FENCE else "")
    + " LIMIT 1)) > 0"
)


DETECTIONS: dict[str, Detection] = {
    "error_spikes": Detection(
        ("url", "status"),
        _error_spike("url", pre_filtered=True, scale_window=True),
        window_sampled=True,
    ),
    "new_country_traffic": Detection(("country",), _new_traffic("country", 3, where="country != ''")),
    "ua_monoculture": Detection(("ua",), _share_spike("ua", "0.25")),
    "new_probe_urls": Detection(
        ("url", "status"),
        _base_group_sql(
            "url, countIf(is_w)__W_SCALE__ AS w_cnt, countIf(is_b) AS b_cnt, avgIf(if(status >= 400, 1.0, 0.0), is_w) * 100 AS w_error_pct",
            "url",
            where="url != ''",
            having="w_cnt > 0 AND b_cnt = 0",
            order_by="w_cnt DESC",
            limit=25,
        ),
        row_filter="match(url, {probe_regex:String})",
        prewhere=_PROBE_PREWHERE,
        window_sampled=True,
    ),
    "proxy_surge": Detection(
        ("p_type",),
        """ , agg AS (SELECT p_type, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt,
            sumIf(countIf(is_w), p_type != '') OVER () AS w_proxy_total,
            sumIf(countIf(is_b), p_type != '') OVER () AS b_proxy_total,
            sum(countIf(is_w)) OVER () AS w_total_all,
            sum(countIf(is_b)) OVER () AS b_total_all FROM base GROUP BY p_type)
    SELECT a.p_type, a.w_cnt, a.b_cnt, a.w_total_all, a.b_total_all FROM agg a
    WHERE a.p_type != '' AND (a.w_proxy_total * 100.0 / nullIf(a.w_total_all, 0)) >= 5
      AND (a.w_proxy_total * 100.0 / nullIf(a.w_total_all, 0)) >= (a.b_proxy_total * 100.0 / nullIf(a.b_total_all, 0)) * 2 + 5 """,
    ),
    "asn_concentration": Detection(("asn",), _share_spike("asn", "0.20", extra_row="WHERE asn IS NOT NULL")),
    "cache_collapse": Detection(
        ("url", "cache"),
        _rate_regression(
            _HIT,
            denom_cond=_CACHEABLE,
            having="w_total >= 5 AND b_total >= 20 AND b_rate >= 0.40 AND w_rate <= b_rate - 0.20 AND w_rate <= b_rate * 0.6",
            order_by="(coalesce(b_rate, 0) - w_rate) DESC",
        ),
    ),
    "cacheability_regression": Detection(("url", "cache"), _rate_regression(_PASS)),
    "latency_regression": Detection(
        ("url", "elapsed"),
        _p95_regression("url", min_w=5, min_b=20, ratio=2.0, min_delta_ms=200),
        row_filter="elapsed IS NOT NULL",
    ),
    "tail_latency": Detection(
        ("url", "elapsed"),
        _base_group_sql(
            "url, round(quantileTDigest(0.99)(elapsed) / 1000.0, 0) AS p99_ms, round(quantileTDigest(0.50)(elapsed) / 1000.0, 0) AS p50_ms, "
            "round(quantileTDigest(0.99)(elapsed) / nullIf(quantileTDigest(0.50)(elapsed), 0), 1) AS ratio, count() AS total",
            "url",
            having="total >= 20 AND ratio > 5",
            order_by="ratio DESC",
            limit=15,
        ),
        row_filter="elapsed IS NOT NULL",
        window_only=True,
    ),
    "cipher_spread": Detection(("ip", "tls_ciphers_sha"), _fingerprint_spread("tls_ciphers_sha", with_ratio=False)),
    "request_size_anomaly": Detection(
        ("ip", "req_header_bytes"),
        _per_ip_outlier("req_header_bytes", 3, "", " ORDER BY w.max_bytes DESC LIMIT 15", ("max_bytes", "avg_bytes")),
        row_filter="req_header_bytes > 0",
        prewhere="custom_fields['req_header_bytes'] != '' AND client_ip != ''",
        baseline_sampled=True,
        window_sampled=True,
    ),
    "connection_abuse": Detection(
        ("ip", "conn_requests"),
        _per_ip_outlier(
            "conn_requests",
            5,
            " AND max_reqs >= 50",
            " AND w.max_reqs >= 50 ORDER BY w.max_reqs DESC LIMIT 15",
            ("max_reqs", "avg_reqs"),
        ),
        row_filter="conn_requests > 0",
        prewhere="custom_fields['conn_requests'] != '' AND client_ip != ''",
        baseline_sampled=True,
        window_sampled=True,
    ),
    "region_latency": Detection(
        ("server_region", "elapsed", "ottfb"),
        _p95_regression(
            "server_region",
            extra_select=", if(countIf(is_w AND ottfb IS NOT NULL) >= 20, round(quantileTDigestIf(0.95)(ottfb, is_w AND ottfb IS NOT NULL) / 1000.0, 0), NULL) AS ottfb_p95",
        ),
        row_filter="elapsed IS NOT NULL AND server_region != ''",
    ),
    "origin_latency_spike": Detection(
        ("ottfb", "url"),
        f""" , overall AS (SELECT {_P95}(ottfb, is_w) / 1000.0 AS w_p95, {_P95}(ottfb, is_b) / 1000.0 AS b_p95 FROM base),
    url_stats AS (SELECT url, count() AS requests, round(quantileTDigest(0.95)(ottfb) / 1000.0, 1) AS p95_ms FROM base WHERE is_w GROUP BY url HAVING requests >= 10)
    SELECT u.url, u.p95_ms, o.w_p95, o.b_p95, u.requests FROM url_stats u CROSS JOIN overall o WHERE o.w_p95 > o.b_p95 * 2 ORDER BY u.p95_ms DESC LIMIT 10 """,
        row_filter="ottfb IS NOT NULL",
    ),
    "origin_error_rate": Detection(
        ("ost",),
        """ , by_status AS (SELECT ost AS status, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt,
            sum(countIf(is_w)) OVER () AS w_total, sum(countIf(is_b)) OVER () AS b_total,
            sumIf(countIf(is_w), ost >= 500) OVER () AS w_5xx, sumIf(countIf(is_b), ost >= 500) OVER () AS b_5xx
            FROM base GROUP BY ost)
    SELECT s.status, s.w_cnt, s.w_total, s.b_total, s.w_5xx, s.b_5xx FROM by_status s
    WHERE s.status >= 500 AND s.w_cnt > 0
      AND (s.w_5xx * 100.0 / nullIf(s.w_total, 0)) >= 1.0 AND (s.w_5xx * 100.0 / nullIf(s.w_total, 0)) > (s.b_5xx * 100.0 / nullIf(s.b_total, 0)) * 2 """,
        row_filter="ost IS NOT NULL",
    ),
    "origin_retries": Detection(
        ("url", "oretries"),
        _base_group_sql(
            "url, count() AS requests, round(avg(oretries), 2) AS avg_retries, max(oretries) AS max_retries",
            "url",
            having="requests >= 5",
            order_by="avg_retries DESC, coalesce(url, '') ASC, isNull(url) ASC",
            limit=insight_result_limit("origin_retries"),
        ),
        row_filter="oretries > 0",
        window_only=True,
    ),
    "origin_ip_failure": Detection(
        ("oip", "ost"),
        """ , stats AS (SELECT oip, count()__W_SCALE__ AS requests, round(countIf(ost >= 500) * 100.0 / nullIf(count(), 0), 1) AS error_pct,
            quantileExactInclusive(0.5)(round(countIf(ost >= 500) * 100.0 / nullIf(count(), 0), 1)) OVER () AS median_rate
            FROM base GROUP BY oip HAVING requests >= 10)
    SELECT s.oip, s.requests, s.error_pct, s.median_rate FROM stats s WHERE s.error_pct > s.median_rate * 3 AND s.error_pct > 5 ORDER BY s.error_pct DESC """,
        row_filter="oip != '' AND ost IS NOT NULL",
        prewhere="custom_fields['oip'] != '' AND custom_fields['ost'] != ''",
        window_only=True,
        window_sampled=True,
    ),
    "content_discovery": Detection(
        ("ip", "url", "status"),
        _base_group_sql(
            "ip, countIf(is_w AND status = 404) AS w_404, countIf(is_w) AS w_total, uniqExactIf(url, is_w AND status = 404) AS w_distinct_404, countIf(is_b AND status = 404) AS b_404",
            "ip",
            where="ip IN (SELECT ip FROM base WHERE is_w AND status = 404 GROUP BY ip HAVING count() >= 20)",
            having="w_404 >= 20 AND w_404 * 1.0 / nullIf(w_total, 0) >= 0.7 AND w_distinct_404 >= 15",
            order_by="w_404 DESC",
            limit=15,
        ),
        row_filter="ip != '' AND url != ''",
    ),
    "referer_monoculture": Detection(("referer",), _share_spike("referer", "0.20", extra_row="WHERE referer != ''")),
    "method_drift": Detection(
        ("method",),
        _share_spike(
            "method",
            "0.10",
            extra_row="WHERE method != '' AND upper(method) NOT IN ('GET', 'HEAD', 'OPTIONS')",
            min_w_cnt=20,
            multiplier=2,
            delta="0.05",
            w_first=True,
        ),
    ),
    "new_asn_traffic": Detection(("asn",), _new_traffic("asn", 20, where="asn IS NOT NULL")),
    "asn_hosting_shift": Detection(
        ("asn", "p_type"),
        _base_group_sql(
            "asn, countIf(is_w AND p_type = 'hosting') AS w_hosting, countIf(is_w) AS w_total, countIf(is_b AND p_type = 'hosting') AS b_hosting, countIf(is_b) AS b_total",
            "asn",
            where="asn IN (SELECT asn FROM base WHERE is_w GROUP BY asn HAVING count() >= 50)",
            having="w_total >= 50 AND (w_hosting * 1.0 / w_total) >= 0.3 AND (b_total = 0 OR (w_hosting * 1.0 / w_total) >= (b_hosting * 1.0 / nullIf(b_total, 0)) * 3 + 0.10)",
            order_by="w_hosting DESC",
            limit=15,
        ),
        row_filter="asn IS NOT NULL AND p_type != ''",
    ),
    "metro_delivery_degradation": Detection(
        ("metro", "delivery_rate"),
        _base_group_sql(
            "metro, quantileTDigestIf(0.5)(delivery_rate, is_w) AS w_med, quantileTDigestIf(0.5)(delivery_rate, is_b) AS b_med, countIf(is_w) AS w_total, countIf(is_b) AS b_total",
            "metro",
            where="metro IN (SELECT metro FROM base WHERE is_w GROUP BY metro HAVING count() >= 20)",
            having="w_total >= 20 AND b_total >= 50 AND w_med > 0 AND b_med > 0 AND w_med <= b_med * 0.5",
            order_by="(b_med - w_med) DESC",
            limit=15,
        ),
        row_filter="metro != '' AND delivery_rate > 0",
    ),
    "connection_type_mix": Detection(
        ("c_type", "c_speed"),
        _share_spike("c_type, c_speed", "0.15", min_w_cnt=20, multiplier=2, delta="0.05", limit=15, w_first=True),
        row_filter="c_type != ''",
    ),
    "pop_latency_regression": Detection(
        ("pop", "elapsed"), _p95_regression("pop"), row_filter="pop != '' AND elapsed IS NOT NULL"
    ),
    "http3_fallback": Detection(
        ("transport",),
        """ SELECT w_quic, w_total, b_quic, b_total FROM (
        SELECT countIf(is_w AND lower(transport) = 'quic') AS w_quic, countIf(is_w) AS w_total,
               countIf(is_b AND lower(transport) = 'quic') AS b_quic, countIf(is_b) AS b_total FROM base)
    WHERE w_total >= 100 AND b_total >= 100 AND b_quic * 1.0 / nullIf(b_total, 0) >= 0.30
      AND w_quic * 1.0 / nullIf(w_total, 0) <= b_quic * 1.0 / nullIf(b_total, 0) - 0.20 """,
        row_filter="transport != ''",
    ),
    "cache_hit_cliff": Detection(
        ("cache",),
        f""" SELECT w_hits, w_cacheable, b_hits, b_cacheable FROM (
        SELECT countIf(is_w AND {_HIT}) AS w_hits, countIf(is_w AND {_CACHEABLE}) AS w_cacheable,
               countIf(is_b AND {_HIT}) AS b_hits, countIf(is_b AND {_CACHEABLE}) AS b_cacheable FROM base)
    WHERE w_cacheable >= 100 AND b_cacheable >= 200 AND (b_hits * 1.0 / nullIf(b_cacheable, 0)) >= 0.40
      AND (w_hits * 1.0 / nullIf(w_cacheable, 0)) <= (b_hits * 1.0 / nullIf(b_cacheable, 0)) - 0.15 """,
    ),
    "payload_compression_regression": Detection(
        ("url", "status", "resp_bytes", "resp_header_content_encoding"),
        _rate_regression(
            "NOT match(lower(resp_header_content_encoding), 'gzip|br|zstd|deflate')",
        ),
        row_filter="status = 200 AND resp_bytes >= 1024 AND url != '' AND match(url, {compress_regex:String})",
    ),
    "session_harvesting": Detection(
        ("ip", "edge_sid"),
        """ , win AS (SELECT ip, uniqExactIf(edge_sid, is_w) AS w_sessions, countIf(is_w) AS w_reqs, uniqExactIf(edge_sid, is_b) AS b_sessions FROM base WHERE ip IN (SELECT ip FROM base WHERE is_w GROUP BY ip HAVING uniqExact(edge_sid) >= 20) GROUP BY ip HAVING w_sessions >= 20)
    SELECT ip, w_sessions, w_reqs, b_sessions FROM win WHERE w_sessions > b_sessions * 2 + 10 ORDER BY w_sessions DESC LIMIT 15 """,
        row_filter="ip != '' AND edge_sid != ''",
    ),
    "timeout_split": Detection(
        ("oconnect_ms", "ottfb"),
        f""" , prepared AS (SELECT oconnect_ms, greatest(ottfb / 1000.0 - oconnect_ms, 0) AS read_ms, _sample_weight, is_w, is_b FROM base),
    agg AS (SELECT {_P95}(oconnect_ms, is_w) AS w_conn, {_P95}(oconnect_ms, is_b) AS b_conn,
               {_P95}(read_ms, is_w) AS w_read, {_P95}(read_ms, is_b) AS b_read, countIf(is_w) AS w_total, countIf(is_b) AS b_total FROM prepared)
    SELECT w_conn, b_conn, w_read, b_read, w_total, b_total FROM agg
    WHERE w_total >= 50 AND b_total >= 100 AND ((w_conn >= b_conn * 2 AND w_conn - b_conn >= 50) OR (w_read >= b_read * 2 AND w_read - b_read >= 100)) """,
        row_filter="oconnect_ms IS NOT NULL AND ottfb IS NOT NULL",
    ),
    "waf_signal_spikes": Detection(
        ("signal",),
        _base_group_sql(
            "signal, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt, w_cnt * 1.0 / greatest(b_cnt * 1.0 / {baseline_hours:Float64} * {window_hours:Float64}, 0.5) AS spike_ratio",
            "signal",
            having="w_cnt >= 3 AND w_cnt > b_cnt * 1.0 / {baseline_hours:Float64} * {window_hours:Float64} * 2 + 2",
            order_by="spike_ratio DESC",
            limit=15,
        ),
        row_filter="custom_fields['waf_sig'] != ''",
    ),
    "low_and_slow": Detection(
        ("ip", "url", "sec"),
        _base_group_sql(
            "ip, count() AS hits, uniqCombined(url) AS distinct_paths, toInt64(max(sec) - min(sec)) AS span_s, round(count() * 1.0 / nullIf(toInt64(max(sec) - min(sec)), 0), 5) AS rps",
            "ip",
            having="hits >= 5 AND distinct_paths >= 3 AND span_s >= 600 AND count() * 1.0 / nullIf(span_s, 0) < 0.2",
            order_by="distinct_paths DESC, span_s DESC",
            limit=15,
        ),
        row_filter="ip != ''",
        prewhere=_PROBE_PREWHERE,
        window_only=True,
    ),
    "credential_enumeration": Detection(
        ("ip", "url", "status"),
        _base_group_sql(
            "ip, countIf(is_w AND status IN (401, 403)) AS w_denied, countIf(is_w) AS w_attempts, uniqExactIf(url, is_w) AS w_paths, countIf(is_b AND status IN (401, 403)) AS b_denied",
            "ip",
            where="ip IN (SELECT ip FROM base WHERE is_w AND status IN (401, 403) GROUP BY ip HAVING count() >= 20)",
            having="w_denied >= 20 AND w_denied * 1.0 / nullIf(w_attempts, 0) >= 0.5 AND w_denied > b_denied / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3 + 5",
            order_by="w_denied DESC",
            limit=15,
        ),
        row_filter="ip != '' AND url != '' AND match(url, {auth_regex:String})",
    ),
    "network_asn_health": Detection(
        ("asn", "ploss", "rtt_var", "retrans"),
        f""" , health AS (SELECT asn, avgIf(ploss, is_w) AS w_ploss, avgIf(ploss, is_b) AS b_ploss, {_P95}(rtt_var, is_w) AS w_jitter, {_P95}(rtt_var, is_b) AS b_jitter,
            avgIf(retrans, is_w) AS w_retrans, avgIf(retrans, is_b) AS b_retrans, countIf(is_w)__W_SCALE__ AS w_total, countIf(is_b)__B_SCALE__ AS b_total
        FROM base __CAND_FILTER__ GROUP BY asn HAVING w_total >= 50 AND b_total >= 100)
    SELECT asn, w_ploss, b_ploss, w_jitter, b_jitter, w_retrans, b_retrans, w_total, b_total FROM health
    WHERE ((coalesce(w_ploss, 0) >= 0.02 AND coalesce(w_ploss, 0) >= coalesce(b_ploss, 0) * 2 + 0.005)
        OR (w_jitter >= b_jitter * 2 AND w_jitter - b_jitter >= 20000) OR (coalesce(w_retrans, 0) >= coalesce(b_retrans, 0) * 2 + 0.5))
    ORDER BY coalesce(w_ploss, 0) DESC, w_jitter DESC LIMIT 15 """,
        row_filter="asn IS NOT NULL",
        prewhere="custom_fields['asn'] != ''",
        baseline_sampled=True,
        window_sampled=True,
    ),
    "city_surges": Detection(
        ("city", "region", "country"),
        _base_group_sql(
            f"{_CITY_LABEL}, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt, w_cnt * 1.0 / greatest(b_cnt * 1.0 / greatest({{baseline_hours:Float64}}, 1.0) * {{window_hours:Float64}}, 1.0) AS spike_ratio",
            "city, region, country",
            where="(city, region, country) IN (SELECT city, region, country FROM base WHERE is_w GROUP BY city, region, country HAVING count() >= 20)",
            having="w_cnt >= 20 AND w_cnt > b_cnt / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3",
            order_by="spike_ratio DESC",
            limit=15,
        ),
        row_filter="city != ''",
    ),
    "city_error_spikes": Detection(
        ("city", "region", "country", "status"),
        _error_spike(
            _CITY_LABEL,
            group_by="city, region, country",
            status_min=400,
            min_w=10,
            min_rate="0.10",
            min_b=50,
            multiplier=3,
        ),
        row_filter="city != ''",
    ),
    "city_latency_regressions": Detection(
        ("city", "region", "country", "elapsed"),
        _p95_regression(_CITY_LABEL, group_by="city, region, country", min_w=10, min_b=50, ratio=3.0, min_delta_ms=500),
        row_filter="city != '' AND elapsed IS NOT NULL",
    ),
    "new_city_traffic": Detection(
        ("city", "region", "country"),
        _new_traffic(_CITY_LABEL, 5, group_by="city, region, country"),
        row_filter="city != ''",
    ),
    "asn_metro_performance": Detection(
        ("asn", "metro", "tcp_rtt", "country"),
        _base_group_sql(
            "asn, metro, quantileTDigestIf(0.50)(tcp_rtt, is_w) / 1000.0 AS w_med, quantileTDigestIf(0.50)(tcp_rtt, is_b) / 1000.0 AS b_med, countIf(is_w) AS w_total, countIf(is_b) AS b_total",
            "asn, metro",
            where="(asn, metro) IN (SELECT asn, metro FROM base WHERE is_w GROUP BY asn, metro HAVING count() >= 20)",
            having="w_total >= 20 AND b_total >= 50 AND w_med >= b_med * 1.5 AND w_med - b_med >= 20",
            order_by="(w_med - b_med) DESC",
            limit=15,
        ),
        row_filter="asn IS NOT NULL AND metro != '' AND tcp_rtt > 0 AND country = 'US'",
    ),
    "cache_ttl_mismatch": Detection(
        ("url", "ttl", "hits", "age"),
        _base_group_sql(
            "url AS label, round(avg(ttl), 0) AS avg_ttl, round(avg(hits), 1) AS avg_hits, round(avg(age), 0) AS avg_age, count() AS sample_count",
            "url",
            having="sample_count >= 10 AND avg(hits) < 2 AND avg(ttl) > 60",
            order_by="avg(ttl) DESC",
            limit=20,
        ),
        row_filter="ttl > 0 AND hits IS NOT NULL AND age IS NOT NULL",
        window_only=True,
    ),
    "image_optimization_opportunities": Detection(
        ("url", "status", "resp_bytes", "ua"),
        _base_group_sql(
            "url, count() AS request_count, sum(resp_bytes) AS total_bytes, round(avg(resp_bytes) / 1024, 1) AS avg_kb, (sum(if(ua ILIKE '%Mobi%' OR ua ILIKE '%Android%' OR ua ILIKE '%iPhone%', 1, 0)) * 1.0 / nullIf(count(), 0)) AS mobile_ratio",
            "url",
            having="total_bytes > 1024 * 512",
            order_by="total_bytes DESC",
            limit=15,
        ),
        row_filter=(
            "status = 200 AND (url ILIKE '%.jpg%' OR url ILIKE '%.jpeg%' OR url ILIKE '%.png%' OR url ILIKE '%.gif%') "
            "AND url NOT ILIKE '%auto=webp%' AND url NOT ILIKE '%format=auto%' AND url NOT ILIKE '%format=webp%' AND url NOT ILIKE '%format=avif%'"
        ),
        window_only=True,
    ),
    "shield_path_degradation": Detection(
        ("rid", "prid", "pop", "ottfb", "edge"),
        """ , shield_logs AS (SELECT custom_fields['prid'] AS prid, custom_fields['pop'] AS pop, toFloat64OrNull(custom_fields['ottfb']) AS ottfb FROM request_facts PREWHERE __SHIELD_PREWHERE__ AND custom_fields['edge'] IN ('0', 'false', 'False', 'FALSE') AND custom_fields['prid'] != '' AND custom_fields['ottfb'] != '' WHERE __SHIELD_FENCE__toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL),
    joined AS (SELECT e.pop AS edge_pop, if(ifNull(s.prid, '') = '', 'Direct to Origin', s.pop) AS shield_pop,
               (e.ottfb - ifNull(s.ottfb, 0)) / 1000.0 AS transit_ms, e._sample_weight AS _sample_weight, e.is_w AS is_w, e.is_b AS is_b
        FROM base e LEFT JOIN shield_logs s ON s.prid = e.rid WHERE e.edge IN ('1', 'true', 'True', 'TRUE') AND e.rid != '')
    SELECT edge_pop, shield_pop, quantileIf(0.50)(transit_ms, is_w) AS w_p50, quantileIf(0.50)(transit_ms, is_b) AS b_p50, countIf(is_w)__W_SCALE__ AS w_cnt
    FROM joined GROUP BY edge_pop, shield_pop HAVING w_cnt >= 5 AND w_p50 > b_p50 * 1.5 ORDER BY (w_p50 / nullIf(b_p50, 0)) DESC LIMIT 20 """,
        row_filter=f"custom_fields['ottfb'] != '' AND ottfb IS NOT NULL AND (rid != '' OR prid != '') AND {_SHIELD_IN_WINDOW}",
        prewhere=(
            "custom_fields['ottfb'] != '' AND "
            "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE', '0', 'false', 'False', 'FALSE')"
        ),
        baseline_sampled=True,
        window_sampled=True,
    ),
    "repeated_patterns": Detection(
        ("sec", "ip", "ua"),
        _beaconing("ip", "uniqExact(ua)"),
        row_filter="NOT (ua != '' AND match(ua, {bot_ua_regex:String}))",
        window_only=True,
        prewhere="client_ip != ''",
    ),
    "stale_browser_version": Detection(
        ("ip", "ua", "chrome_version"),
        """ , win AS (SELECT chrome_version, countIf(is_w)__W_SCALE__ AS w_reqs, uniqCombinedIf(ip, is_w) AS w_ips, countIf(is_b)__B_SCALE__ AS b_reqs FROM base GROUP BY chrome_version HAVING w_reqs >= 500)
    SELECT concat('Chrome ', chrome_version) AS label, w_reqs, w_ips,
        w_reqs * 1.0 / greatest(b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64}, 1.0) AS surge_ratio
    FROM win WHERE w_reqs > b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2.5 ORDER BY surge_ratio DESC LIMIT 10 """,
        row_filter=(
            "positionCaseInsensitive(ua, 'chrome') > 0 "
            "AND NOT multiSearchAnyCaseInsensitive(ua, ['bot', 'crawler', 'spider']) "
            f"AND {_STALE_CHROME_IN_WINDOW}"
        ),
        prewhere=_STALE_CHROME_WIN_FILTER,
        baseline_sampled=True,
        window_sampled=True,
    ),
    "orphaned_deep_crawl": Detection(
        ("ip", "url", "referer"),
        """ , win AS (SELECT ip, countIf(is_w) AS w_reqs, uniqExactIf(url, is_w) AS w_distinct_urls, countIf(is_b) AS b_reqs FROM base GROUP BY ip HAVING w_reqs >= 50 AND w_distinct_urls >= 10)
    SELECT ip AS label, w_reqs, w_distinct_urls, b_reqs, w_reqs * 1.0 / greatest(toFloat64(w_distinct_urls), 1.0) AS requests_per_url,
        w_reqs * 1.0 / greatest(b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64}, 1.0) AS surge_ratio
    FROM win ORDER BY w_reqs DESC LIMIT 15 """,
        row_filter="startsWith(url, '/') AND countSubstrings(url, '/') >= 3 AND position(url, '.') = 0 AND ((referer = '' AND (bitAnd(capture_v1, 32768) != 0 OR (capture_v1 = 0 AND mapContains(custom_fields, 'referer')))) OR referer = '-')",
        prewhere="custom_fields['referer'] IN ('', '-')",
        baseline_sampled=True,
    ),
    "residential_fingerprint_dispersion": Detection(
        ("ja4", "ip", "asn", "p_type"),
        _base_group_sql(
            "ja4 AS label, uniqExactIf(ip, is_w) AS w_ips, uniqExactIf(asn, is_w) AS w_asns, countIf(is_w) AS w_requests, uniqExactIf(ip, is_b) AS b_ips, w_asns * 1.0 / greatest(toFloat64(uniqExactIf(asn, is_b)), 1.0) AS asn_expansion_ratio",
            "ja4",
            where="ja4 IN (SELECT ja4 FROM base WHERE is_w GROUP BY ja4 HAVING uniqExact(ip) >= 30 AND uniqExact(asn) >= 5)",
            having="w_ips >= 30 AND w_asns >= 5",
            order_by="asn_expansion_ratio DESC",
            limit=10,
        ),
        row_filter="ja4 != '' AND p_type != 'hosting'",
    ),
    "vary_fragmentation": Detection(
        ("url", "resp_vary", "cache"),
        _base_group_sql(
            f"url, resp_vary, count() AS total, countIf({_HIT}) AS hits, countIf({_CACHEABLE}) AS cacheable",
            "url, resp_vary",
            having="total >= 20",
            order_by="total DESC",
            limit=insight_result_limit("vary_fragmentation"),
        ),
        prewhere=(
            f"({COLUMNS['resp_vary']} = '*' "
            f"OR multiSearchAnyCaseInsensitive({COLUMNS['resp_vary']}, ['cookie', 'user-agent']))"
        ),
        window_only=True,
    ),
    "ddos_detection_events": Detection(
        ("timestamp", "ddos_detected"),
        """ SELECT formatDateTime(bucket_ts, '%Y-%m-%dT%H:%i:%SZ') AS bucket, ddos_reqs, total
            FROM (
                SELECT toStartOfFiveMinutes(timestamp) AS bucket_ts,
                    countIf(ddos_detected IN ('1', 'true', 'True', 'TRUE')) AS ddos_reqs,
                    count() AS total
                FROM base
                GROUP BY bucket_ts
                HAVING ddos_reqs >= 1
                ORDER BY ddos_reqs DESC
                LIMIT 15
            )
            ORDER BY ddos_reqs DESC """,
        window_only=True,
    ),
    "fastly_error_spike": Detection(
        ("fastly_error",),
        _base_group_sql(
            "fastly_error, countIf(is_w) AS w_cnt, countIf(is_b) AS b_cnt",
            "fastly_error",
            having=(
                "w_cnt >= 5 AND (b_cnt = 0 OR "
                "w_cnt > b_cnt / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2)"
            ),
            order_by="w_cnt DESC",
            limit=insight_result_limit("fastly_error_spike"),
        ),
        prewhere="custom_fields['fastly_error'] != ''",
    ),
    "crawler_disparity": Detection(
        ("ua", "referer", "ip", "resp_bytes"),
        f""" , pre AS (SELECT ua, referer, ip, _sample_weight, is_w, is_b, is_bot_ua, bot_resp_bytes,
            if(NOT is_bot_ua AND ip != '', multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher']), 0) AS is_ref_ua
        FROM base),
    tagged AS (SELECT ip, referer, bot_resp_bytes, _sample_weight, is_w, is_b, is_bot_ua,
            if(is_bot_ua, lower(ua), '') AS ua_lower,
            toLowCardinality(if(is_bot_ua, extract(ua_lower, {_CRAWLER_TOKEN}), '')) AS raw_tok,
            toLowCardinality(if(is_bot_ua AND position(ua_lower, 'http') > 0, extract(ua_lower, 'https?://(?:www\\.)?([^/.:;[:space:])]+)'), '')) AS ua_dom,
            toLowCardinality(if(NOT is_bot_ua AND ip != '' AND is_ref_ua,
                lower(extract(ua, '(?i)([a-z0-9]+)-(?:user|externalfetcher)')), '')) AS ua_ref_tok
        FROM pre),
    classified AS (SELECT ip, bot_resp_bytes, _sample_weight, is_w, is_b, is_bot_ua, raw_tok, ua_dom,
            toLowCardinality(if(is_bot_ua AND raw_tok != '', {_BOT_STEM}, '')) AS bot_stem,
            toLowCardinality(if(ua_ref_tok != '', ua_ref_tok,
                if(NOT is_bot_ua AND ip != '' AND referer != '' AND referer != '-',
                    splitByChar('.', domainWithoutWWW(lower(domain(referer))))[1], ''))) AS ref_stem
        FROM tagged),
    gs AS (SELECT grouping(bot_stem) AS g_bot, grouping(ref_stem) AS g_ref,
            bot_stem, ref_stem, is_w,
            minIf(raw_tok, raw_tok != '') AS raw_tok, max(ua_dom) AS ua_dom,
            countIf(is_w)__W_SCALE__ AS w_cnt, countIf(is_b)__B_SCALE__ AS b_cnt,
            sumIf(bot_resp_bytes, is_w AND is_bot_ua)__W_SCALE__ AS w_b,
            sumIf(bot_resp_bytes, is_b AND is_bot_ua)__B_SCALE__ AS b_b,
            uniqCombinedStateIf(ip, ref_stem != '') AS ip_state
        FROM classified
        WHERE bot_stem != '' OR ref_stem != ''
        GROUP BY GROUPING SETS ((bot_stem), (ref_stem, is_w))
        HAVING (g_bot = 0 AND bot_stem != '' AND w_cnt >= 50) OR (g_ref = 0 AND ref_stem != '')),
    with_bots AS (SELECT g_ref, ref_stem, replaceRegexpAll(ref_stem, '[aeiou]', '') AS ref_cons,
            is_w, (NOT is_w) AS is_b, ip_state,
            row_number() OVER () AS rn,
            min(g_ref) OVER () AS min_g_ref,
            groupArrayIf((bot_stem, replaceRegexpAll(bot_stem, '[aeiou]', ''), raw_tok, ua_dom, w_cnt, b_cnt, w_b, b_b), g_bot = 0 AND bot_stem != '' AND w_cnt >= 50) OVER () AS bots
        FROM gs),
    expanded AS (SELECT g_ref, ref_stem, ref_cons, is_w, is_b, ip_state,
            b.1 AS bot_stem, b.2 AS bot_cons, b.3 AS raw_tok, b.4 AS ua_dom,
            b.5 AS w_crawls, b.6 AS b_crawls, b.7 AS w_bytes, b.8 AS b_bytes
        FROM (SELECT g_ref, ref_stem, ref_cons, is_w, is_b, ip_state, bots FROM with_bots WHERE length(bots) > 0 AND (g_ref = 0 OR (min_g_ref = 1 AND rn = 1))) AS wb ARRAY JOIN bots AS b),
    combined AS (SELECT bot_stem, any(raw_tok) AS raw_tok, any(w_crawls) AS w_crawls, any(b_crawls) AS b_crawls,
            any(w_bytes) AS w_bytes, any(b_bytes) AS b_bytes,
            uniqCombinedMergeIf(ip_state, g_ref = 0 AND ref_stem != '' AND toBool(is_w) AND (bot_stem = ref_stem OR (length(bot_cons) >= 3 AND bot_cons = ref_cons) OR (length(bot_stem) >= 3 AND length(ref_stem) >= 3 AND (position(ref_stem, bot_stem) > 0 OR position(bot_stem, ref_stem) > 0)) OR (ua_dom != '' AND ua_dom = ref_stem))) AS w_referrals,
            uniqCombinedMergeIf(ip_state, g_ref = 0 AND ref_stem != '' AND toBool(is_b) AND (bot_stem = ref_stem OR (length(bot_cons) >= 3 AND bot_cons = ref_cons) OR (length(bot_stem) >= 3 AND length(ref_stem) >= 3 AND (position(ref_stem, bot_stem) > 0 OR position(bot_stem, ref_stem) > 0)) OR (ua_dom != '' AND ua_dom = ref_stem))) AS b_referrals
        FROM expanded GROUP BY bot_stem)
    SELECT c.raw_tok AS label, c.w_crawls, c.w_referrals, c.w_bytes,
        c.w_crawls * 1.0 / greatest(c.w_referrals, 1) AS crawls_per_referral,
        c.b_crawls * 1.0 / greatest(c.b_referrals, 1) AS baseline_crawls_per_referral,
        c.w_bytes * 1.0 / greatest(c.w_referrals, 1) AS bytes_per_referral,
        c.b_bytes * 1.0 / greatest(c.b_referrals, 1) AS baseline_bytes_per_referral,
        0.0 AS bandwidth_share_pct
    FROM combined c
    WHERE c.w_crawls >= 50 AND (c.w_referrals = 0 OR c.w_crawls * 1.0 / greatest(c.w_referrals, 1) >= 100.0 OR c.w_bytes * 1.0 / greatest(c.w_referrals, 1) >= 1048576.0)
    ORDER BY crawls_per_referral DESC, c.w_bytes DESC LIMIT 10 """,
        prewhere=f"{COLUMNS['ua']} != '' AND (({COLUMNS['referer']} != '' AND {COLUMNS['referer']} != '-') OR multiSearchAnyCaseInsensitive({COLUMNS['ua']}, {_CRAWLER_UA_NEEDLES}) OR multiSearchAnyCaseInsensitive({COLUMNS['ua']}, ['-user', '-externalfetcher']))",
        baseline_sampled=True,
        window_sampled=True,
    ),
}


def botnet_grouping(fingerprint_column: str) -> Detection:
    """Botnet grouping keyed on the JA4 fingerprint when logged, else JA3."""
    if fingerprint_column not in ("ja4", "ja3"):
        raise ValueError("fingerprint column must be ja4 or ja3")
    return Detection(("ip", fingerprint_column), _fingerprint_spread(fingerprint_column, with_ratio=True))


def rewrite_materialized_cf(
    sql: str, params: Mapping[str, Any] | None = None, *, use_cf: bool = False, table: str | None = None
) -> str:
    """Rewrite known ``custom_fields[...]`` references to materialized ``_cf_*`` columns when enabled."""
    return rewrite_materialized_cf_sql(sql, params, table=table) if use_cf else sql


def _orphaned_deep_crawl_where(target: str, row_filter_sql: str) -> str:
    ref_col = _column_expr("referer", target)
    od_ref_cond = (
        f"(({ref_col} = '' AND (bitAnd(capture_v1, 32768) != 0 "
        f"OR (capture_v1 = 0 AND mapContains(custom_fields, 'referer')))) OR {ref_col} = '-')"
        if "mapContains(custom_fields, 'referer')" in row_filter_sql
        else f"(({ref_col} = '' AND bitAnd(capture_v1, 32768) != 0) OR {ref_col} = '-')"
    )
    return f"startsWith(url, '/') AND countSubstrings(url, '/') >= 3 AND position(url, '.') = 0 AND {od_ref_cond}"


def _orphaned_deep_crawl_subwindow_clause(
    *,
    row_sample_stride: int,
    window_start: datetime | None,
    window_end: datetime | None,
    est_window_rows: float | None,
) -> str:
    if row_sample_stride <= 1 or window_start is None or window_end is None:
        return ""
    sub_s = trailing_subwindow_seconds(
        _to_utc_epoch_s(window_end) - _to_utc_epoch_s(window_start),
        est_window_rows,
        min_seconds=1200,
    )
    if sub_s is None:
        return ""
    return f" AND event_timestamp >= toDateTime({_to_utc_epoch_s(window_end) - sub_s}, 'UTC')"


def orphaned_deep_crawl_window_sql(
    detection: Detection,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    est_window_rows: float | None = None,
    filter_clause: str = "",
    table: str | None = None,
) -> str:
    """Phase 1: window-only qualifying IPs with request and distinct URL counts."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    ip_col = _column_expr("ip", target)
    ip_guard = "AND isNotNull(client_ip) " if is_v2 else ""
    od_hash = f" AND cityHash64({ip_col}) % {max(1, row_sample_stride)} = 0" if row_sample_stride > 1 else ""
    od_sub_clause = _orphaned_deep_crawl_subwindow_clause(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        est_window_rows=est_window_rows,
    )
    prewhere_sql = _prewhere_for_table("orphaned_deep_crawl", detection.prewhere, target)
    row_filter_sql = _row_filter_for_table("orphaned_deep_crawl", detection.row_filter, target)
    od_where = _orphaned_deep_crawl_where(target, row_filter_sql)
    if filter_clause:
        od_where = f"{od_where} AND ({filter_clause})"
    if batch_fence:
        od_where = f"{batch_fence} AND {od_where}"
    weighted = weight_counts and not constant_sample_weight
    w_cnt_expr = f"sum({_sample_weight_sql(target)})" if weighted else "count()"
    sql = (
        "/* insight:orphaned_deep_crawl_window */ "
        f"SELECT {ip_col} AS ip, {w_cnt_expr} AS w_reqs, uniqExact(url) AS w_distinct_urls "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{od_sub_clause} "
        f"{ip_guard}AND ({prewhere_sql}){od_hash} "
        f"WHERE {od_where} "
        "GROUP BY ip HAVING w_reqs >= 50 AND w_distinct_urls >= 10 "
        "ORDER BY w_reqs DESC LIMIT 15"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def orphaned_deep_crawl_baseline_sql(
    detection: Detection,
    ip_in_sql: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    filter_clause: str = "",
    table: str | None = None,
) -> str:
    """Phase 2: baseline-only request counts for qualifying IPs without re-scanning the window."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    ip_col = _column_expr("ip", target)
    ip_guard = "AND isNotNull(client_ip) " if is_v2 else ""
    b_stride = baseline_sample_stride(baseline_hours) if baseline_sample_plan is None else 1
    b_sample = (
        build_pk_time_sample_clause(
            b_stride=b_stride,
            w_stride=1,
            window_only=False,
            baseline_start=baseline_start,
            window_start=window_start,
            window_end=window_start,
            baseline_sample_plan=baseline_sample_plan,
        )
        if (baseline_sample_plan is not None or b_stride > 1)
        else ""
    )
    prewhere_sql = _prewhere_for_table("orphaned_deep_crawl", detection.prewhere, target)
    row_filter_sql = _row_filter_for_table("orphaned_deep_crawl", detection.row_filter, target)
    od_where = _orphaned_deep_crawl_where(target, row_filter_sql)
    if filter_clause:
        od_where = f"{od_where} AND ({filter_clause})"
    if batch_fence:
        od_where = f"{batch_fence} AND {od_where}"
    weighted = weight_counts and not constant_sample_weight
    b_cnt_expr = f"sum({_sample_weight_sql(target)})" if weighted else "count()"
    sql = (
        "/* insight:orphaned_deep_crawl */ "
        f"SELECT {ip_col} AS ip, {b_cnt_expr} AS b_reqs "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_sample} "
        f"{ip_guard}AND {ip_in_sql} AND ({prewhere_sql}) "
        f"WHERE {od_where} "
        "GROUP BY ip"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def apply_error_spikes_urls(sql: str, err_in_sql: str, url_count: int = 0) -> str:
    """Inline Phase 1 error URLs, always pushing ``url IN ...`` into ``PREWHERE``."""
    del url_count
    base_sql = re.sub(
        r"err_w_urls AS \(.*?\),\s*base AS \(",
        "base AS (",
        sql,
        count=1,
        flags=re.DOTALL,
    )
    pushed = re.sub(
        r" WHERE url IN \(SELECT url FROM err_w_urls\)(?=\s*\))",
        f" AND url IN {err_in_sql}",
        base_sql,
        count=1,
    )
    if pushed != base_sql:
        return pushed
    pushed = re.sub(
        r" WHERE (.+?) AND url IN \(SELECT url FROM err_w_urls\)(?=\s*\))",
        rf" AND url IN {err_in_sql} WHERE \1",
        base_sql,
        count=1,
    )
    if pushed != base_sql:
        return pushed
    return base_sql.replace("url IN (SELECT url FROM err_w_urls)", f"url IN {err_in_sql}")


def error_spikes_window_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
) -> str:
    """Phase 1: distinct URLs with status >= 500 in the evaluation window only."""
    target = request_facts_read_table() if table is None else table
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    sql = (
        "/* insight:error_spikes_window */ "
        f"SELECT DISTINCT url FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
        f"AND {_column_expr('status', target)} >= 500{where_sql}"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def error_spikes_window_qual_sql(
    err_in_sql: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    filter_clause: str = "",
    table: str | None = None,
) -> str:
    """Phase 1b: window-only error URLs passing ``_error_spike`` floor (w_total >= 3, w_rate >= 0.05)."""
    target = request_facts_read_table() if table is None else table
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    status_expr = _column_expr("status", target)
    sql = (
        "/* insight:error_spikes_window_qual */ "
        f"SELECT url FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
        f"AND url IN {err_in_sql}{filter_pred}{where_sql} "
        "GROUP BY url "
        f"HAVING count(){w_scale} >= 3 AND countIf({status_expr} >= 500) * 1.0 / nullIf(count(), 0) >= 0.05"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def _base_sql(
    detection: Detection,
    insight_id: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    has_url_is_probe: bool = False,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    est_window_rows: float | None = None,
    edge_only: bool = False,
    include_ips: bool = True,
) -> str:
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    prewhere_sql = _prewhere_for_table(insight_id, detection.prewhere, target)
    row_filter_sql = _row_filter_for_table(insight_id, detection.row_filter, target)
    projection = ", ".join(f"{_column_expr(column, target)} AS {column}" for column in detection.columns)
    lower = "{window_start:DateTime64(3)}" if detection.window_only else "{baseline_start:DateTime64(3)}"
    scope = " AND ".join(visible_fact_clauses("request", table=target))
    sample_weight_inline = _sample_weight_sql(target)
    eff_b_plan = baseline_sample_plan if (detection.baseline_sampled and not detection.window_only) else None
    if eff_b_plan is not None:
        b_stride = 1
        b_scale = format_sample_weight_scale(eff_b_plan[1])
    else:
        b_stride = (
            baseline_sample_stride(baseline_hours) if (detection.baseline_sampled and not detection.window_only) else 1
        )
        b_scale = f" * {b_stride}" if b_stride > 1 else ""
    if detection.window_sampled:
        base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
        w_stride = max(base_w_stride, max(1, row_sample_stride))
    else:
        w_stride = 1
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    time_sample = build_pk_time_sample_clause(
        b_stride=b_stride,
        w_stride=w_stride,
        window_only=detection.window_only,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        baseline_sample_plan=eff_b_plan,
    )
    lead_cte = ""
    cand_filter_fallback = ""
    cand_prewhere = ""
    if window_start is not None and insight_id in ("request_size_anomaly", "connection_abuse"):
        col_name = "req_header_bytes" if insight_id == "request_size_anomaly" else "conn_requests"
        win_floor = 3 if insight_id == "request_size_anomaly" else 5
        cnt_expr = f"sum({sample_weight_inline})" if (weight_counts and not constant_sample_weight) else "count()"
        win_ip_sql = (
            f"SELECT client_ip FROM {target} PREWHERE {scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
            f"AND ({prewhere_sql}) WHERE {_column_expr(col_name, target)} > 0 "
            f"GROUP BY client_ip HAVING {cnt_expr}{w_scale} >= {win_floor}"
        )
        cand_prewhere = f" AND client_ip IN ({win_ip_sql})"
    elif insight_id == "request_size_anomaly":
        cand_filter_fallback = "WHERE ip IN (SELECT ip FROM base WHERE is_w GROUP BY ip HAVING count() >= 3)"
    elif insight_id == "connection_abuse":
        cand_filter_fallback = "WHERE ip IN (SELECT ip FROM base WHERE is_w GROUP BY ip HAVING count() >= 5)"
    elif insight_id == "crawler_disparity":
        ua_col = _column_expr("ua", target)
        if is_v2:
            bot_rb = "if(is_bot_ua, ifNull(toInt64(`_cf_resp_bytes`), toInt64(0)), toInt64(0))"
        else:
            rb_raw = "custom_fields['resp_bytes']"
            bot_rb = f"if(is_bot_ua AND {rb_raw} != '', coalesce(toInt64OrNull({rb_raw}), toInt64(0)), toInt64(0))"
        projection = (
            f"{ua_col} AS ua, {_column_expr('referer', target)} AS referer, {_column_expr('ip', target)} AS ip, "
            f"multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES}) AS is_bot_ua, "
            f"{bot_rb} AS bot_resp_bytes"
        )
    elif insight_id == "ddos_detection_events" and is_v2:
        projection = "event_timestamp AS timestamp, `_cf_ddos_detected` AS ddos_detected"
    elif insight_id == "low_and_slow":
        ls_ip = "assumeNotNull(client_ip)" if is_v2 else _column_expr("ip", target)
        projection = f"{ls_ip} AS ip, {_column_expr('url', target)} AS url, event_timestamp"
    elif insight_id == "network_asn_health":
        if is_v2:
            ploss_expr = "`_cf_ploss`"
            rtt_var_expr = "toFloat64(`_cf_rtt_var`)"
            retrans_expr = "toFloat64(`_cf_retrans`)"
        else:
            ploss_expr = f"if(custom_fields['ploss'] != '', {COLUMNS['ploss']}, NULL)"
            rtt_var_expr = f"if(custom_fields['rtt_var'] != '', {COLUMNS['rtt_var']}, NULL)"
            retrans_expr = f"if(custom_fields['retrans'] != '', {COLUMNS['retrans']}, NULL)"
        projection = (
            f"{_column_expr('asn', target)} AS asn, {ploss_expr} AS ploss, "
            f"{rtt_var_expr} AS rtt_var, {retrans_expr} AS retrans"
        )
    elif window_start is not None and insight_id == "orphaned_deep_crawl":
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        ip_col = _column_expr("ip", target)
        ip_guard = "AND isNotNull(client_ip) " if is_v2 else ""
        od_hash = f" AND cityHash64({ip_col}) % {max(1, row_sample_stride)} = 0" if row_sample_stride > 1 else ""
        od_sub_clause = _orphaned_deep_crawl_subwindow_clause(
            row_sample_stride=row_sample_stride,
            window_start=window_start,
            window_end=window_end,
            est_window_rows=est_window_rows,
        )
        od_where = _orphaned_deep_crawl_where(target, row_filter_sql)
        if batch_fence:
            od_where = f"{batch_fence} AND {od_where}"
        win_od_sql = (
            f"SELECT client_ip FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{od_sub_clause} "
            f"{ip_guard}AND ({prewhere_sql}){od_hash} "
            f"WHERE {od_where} GROUP BY client_ip HAVING count() >= 50 AND uniqExact(url) >= 10"
        )
        cand_prewhere = (
            f" AND isNotNull(client_ip){od_hash} AND client_ip IN ({win_od_sql})"
            if is_v2
            else f"{od_hash} AND client_ip IN ({win_od_sql})"
        )

    if insight_id == "new_probe_urls":
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        projection = (
            f"url AS url, if(event_timestamp >= {{window_start:DateTime64(3)}}, {_column_expr('status', target)}, "
            "CAST(NULL, 'Nullable(Int32)')) AS status"
        )
        row_filter = f" AND ({row_filter_sql})" if row_filter_sql else ""
        use_url_probe_col = is_v2 and has_url_is_probe
        base_lead_pre = _URL_IS_PROBE_PREWHERE if use_url_probe_col else prewhere_sql
        lead_prewhere = f"{base_lead_pre} AND {pk_scope}" if base_lead_pre else pk_scope
        lead_probe_where = f" AND ({prewhere_sql})" if use_url_probe_col else ""
        lead_where = f"WHERE {batch_fence} AND " if batch_fence else "WHERE "
        lead_cte = (
            f"probe_w_urls AS (SELECT DISTINCT url FROM {target} PREWHERE {lead_prewhere} "
            f"{lead_where}event_timestamp >= {lower} "
            "AND event_timestamp >= ({window_start:DateTime64(3)} - INTERVAL 2 HOUR) "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{lead_probe_where} AND url != ''{row_filter} "
            "GROUP BY url HAVING sumIf(toUInt64(1), event_timestamp >= {window_start:DateTime64(3)}) > 0 "
            "AND sumIf(toUInt64(1), event_timestamp < {window_start:DateTime64(3)}) = 0), "
        )
        probe_outer_pre = f" AND {_URL_IS_PROBE_PREWHERE}" if use_url_probe_col else ""
        from_where = f" WHERE {batch_fence}" if batch_fence else ""
        from_clause = (
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}"
            f"{probe_outer_pre} AND url IN (SELECT url FROM probe_w_urls)"
            f"{from_where}"
        )
    elif insight_id == "error_spikes":
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        lead_where = f"WHERE {batch_fence} AND " if batch_fence else "WHERE "
        lead_cte = (
            f"err_w_urls AS (SELECT DISTINCT url FROM {target} PREWHERE {_column_expr('status', target)} >= 500 AND {pk_scope} "
            f"{lead_where}event_timestamp >= {{window_start:DateTime64(3)}} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample}), "
        )
        where_parts = [p for p in (batch_fence, f"({row_filter_sql})" if row_filter_sql else "") if p]
        where_clause = (
            f" WHERE {' AND '.join(where_parts)} AND url IN (SELECT url FROM err_w_urls)"
            if where_parts
            else " WHERE url IN (SELECT url FROM err_w_urls)"
        )
        from_clause = (
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{where_clause}"
        )
    elif prewhere_sql:
        row_filter = f" AND ({row_filter_sql})" if row_filter_sql else ""
        if insight_id == "repeated_patterns" or (
            window_start is not None
            and insight_id
            in (
                "crawler_disparity",
                "stale_browser_version",
                "orphaned_deep_crawl",
                "request_size_anomaly",
                "connection_abuse",
                "network_asn_health",
                "origin_ip_failure",
            )
        ):
            where_filter = (
                "" if insight_id == "crawler_disparity" else (f" WHERE ({row_filter_sql})" if row_filter_sql else "")
            )
            pre_order = (
                f" AND ({prewhere_sql}){cand_prewhere}"
                if insight_id in ("request_size_anomaly", "orphaned_deep_crawl")
                else f"{cand_prewhere} AND ({prewhere_sql})"
            )
            from_clause = (
                f"FROM {target} PREWHERE {scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}"
                f"{pre_order}{where_filter}"
            )
        elif insight_id == "low_and_slow":
            pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
            ip_non_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
            ls_hash_ip = "assumeNotNull(client_ip)" if is_v2 else _column_expr("ip", target)
            entity_sample = (
                f" AND cityHash64({ls_hash_ip}) % {max(1, row_sample_stride)} = 0" if row_sample_stride > 1 else ""
            )
            probe_col_pre = f" AND {_URL_IS_PROBE_PREWHERE}" if is_v2 and has_url_is_probe else ""
            ls_sub_clause = _orphaned_deep_crawl_subwindow_clause(
                row_sample_stride=row_sample_stride,
                window_start=window_start,
                window_end=window_end,
                est_window_rows=est_window_rows,
            )
            ls_where = f"({prewhere_sql}) AND {batch_fence}" if batch_fence else f"({prewhere_sql})"
            # Filter scope, window bounds, non-empty IP, and client_ip hash in PREWHERE before ZSTD url scanning.
            from_clause = (
                f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{ls_sub_clause}"
                f"{probe_col_pre} AND {ip_non_empty}{entity_sample}"
                f" WHERE {ls_where}"
            )
        elif insight_id == "vary_fragmentation":
            pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
            vary_col = _column_expr("resp_vary", target)
            fence_where = f"{batch_fence} AND " if batch_fence else ""
            # Single Aho-Corasick pass avoids OR overhead in PREWHERE; WHERE enforces exact '*' equality.
            from_clause = (
                f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} "
                f"AND multiSearchAnyCaseInsensitive({vary_col}, ['*', 'cookie', 'user-agent']) "
                f"WHERE {fence_where}({prewhere_sql}){row_filter}"
            )
        elif insight_id == "impossible_distance":
            pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
            where_clause = f" WHERE {batch_fence}" if batch_fence else ""
            # Every predicate in row_filter is already enforced in PREWHERE.
            from_clause = (
                f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}"
                f" AND ({prewhere_sql}){where_clause}"
            )
        else:
            from_clause = (
                f"FROM {target} PREWHERE {prewhere_sql} WHERE {scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{row_filter}"
            )
    else:
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        where_parts = [p for p in (f"({row_filter_sql})" if row_filter_sql else "", batch_fence) if p]
        where_clause = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
        from_clause = (
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{where_clause}"
        )
    det_sql = _detection_sql_for_table(insight_id, detection.sql, target)
    if insight_id == "low_and_slow":
        det_sql = det_sql.replace(
            "toInt64(max(sec) - min(sec))",
            "toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp)))",
        )
    body_sql = weight_clickhouse_counts(det_sql) if weight_counts else det_sql
    body_sql = body_sql.replace("__CAND_FILTER__", cand_filter_fallback)
    if insight_id == "low_and_slow" and is_v2:
        body_sql = (
            f"SELECT {_v2_format_non_null_ip_sql('ip')} AS ip, hits, distinct_paths, span_s, rps "
            f"FROM ({body_sql}) ORDER BY distinct_paths DESC, span_s DESC"
        )
    sample_weight_sql = "1.0" if constant_sample_weight else sample_weight_inline
    extra_base_cols = (
        (f", {sample_weight_sql} AS _sample_weight" if weight_counts else "")
        if insight_id == "low_and_slow"
        else (
            f", {sample_weight_sql} AS _sample_weight, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            "event_timestamp >= {window_start:DateTime64(3)} AS is_w"
        )
    )
    if insight_id == "shield_path_degradation":
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        weighted = weight_counts and not constant_sample_weight
        if is_v2:
            edge_pre = "isNotNull(`_cf_ottfb`) AND `_cf_edge` IN (0, 1)"
            ottfb_expr = "toFloat64(`_cf_ottfb`)"
            is_edge_expr = "ifNull(`_cf_edge` = 1, 0)"
            is_shield_expr = "ifNull(`_cf_edge` = 0, 0)"
            ottfb_ok = ""
        else:
            edge_pre = (
                "custom_fields['ottfb'] != '' AND "
                "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE', '0', 'false', 'False', 'FALSE')"
            )
            ottfb_expr = "toFloat64OrNull(custom_fields['ottfb'])"
            is_edge_expr = "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')"
            is_shield_expr = "custom_fields['edge'] IN ('0', 'false', 'False', 'FALSE')"
            ottfb_ok = "ottfb IS NOT NULL"
        probe_sql = _shield_in_window_sql(target)
        where_parts = [
            p
            for p in (batch_fence, ottfb_ok, "((is_edge AND rid != '') OR (is_shield AND prid != ''))", probe_sql)
            if p
        ]
        if weighted:
            edge_tuple = "(toLowCardinality(pop), assumeNotNull(ottfb), is_w, _sample_weight)"
            sw_select = f", {sample_weight_inline} AS _sample_weight"
            e_sw_proj = ", e.4 AS _sample_weight"
            w_cnt_expr = f"sumIf(_sample_weight, is_w){w_scale}"
        else:
            edge_tuple = "(toLowCardinality(pop), assumeNotNull(ottfb), is_w)"
            sw_select = ""
            e_sw_proj = ""
            w_cnt_expr = f"countIf(is_w){w_scale}"
        if edge_only:
            if is_v2:
                e_pre = "isNotNull(`_cf_ottfb`) AND `_cf_edge` = 1"
                e_ottfb_ok = ""
                e_ottfb = "toFloat64(`_cf_ottfb`)"
            else:
                e_pre = "custom_fields['ottfb'] != '' AND custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')"
                e_ottfb_ok = "toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL"
                e_ottfb = "assumeNotNull(toFloat64OrNull(custom_fields['ottfb']))"
            e_where_parts = [p for p in (batch_fence, e_ottfb_ok, "custom_fields['rid'] != ''", probe_sql) if p]
            if weighted:
                e_sw_expr = sample_weight_inline
                e_w_cnt = f"sumIf({e_sw_expr}, event_timestamp >= {{window_start:DateTime64(3)}}){w_scale}"
            else:
                e_w_cnt = f"countIf(event_timestamp >= {{window_start:DateTime64(3)}}){w_scale}"
            sql = (
                "/* insight:shield_path_degradation */ "
                "SELECT toLowCardinality(custom_fields['pop']) AS edge_pop, 'Direct to Origin' AS shield_pop, "
                f"quantileIf(0.50)({e_ottfb} / 1000.0, event_timestamp >= {{window_start:DateTime64(3)}}) AS w_p50, "
                f"quantileIf(0.50)({e_ottfb} / 1000.0, event_timestamp < {{window_start:DateTime64(3)}}) AS b_p50, "
                f"{e_w_cnt} AS w_cnt "
                f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} AND ({e_pre}) "
                f"WHERE {' AND '.join(e_where_parts)} "
                "GROUP BY edge_pop, shield_pop "
                "HAVING w_cnt >= 5 AND w_p50 > b_p50 * 1.5 ORDER BY (w_p50 / nullIf(b_p50, 0)) DESC LIMIT 20"
            )
            return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)
        sql = (
            "/* insight:shield_path_degradation */ WITH base AS ("
            f"SELECT custom_fields['rid'] AS rid, custom_fields['prid'] AS prid, custom_fields['pop'] AS pop, "
            f"{ottfb_expr} AS ottfb, {is_edge_expr} AS is_edge, {is_shield_expr} AS is_shield"
            f"{sw_select}, event_timestamp >= {{window_start:DateTime64(3)}} AS is_w "
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} AND ({edge_pre}) "
            f"WHERE {' AND '.join(where_parts)}), "
            "grp AS ("
            "SELECT if(is_edge, rid, prid) AS req_id, "
            f"groupArrayIf({edge_tuple}, is_edge) AS edges, "
            "groupArrayIf((toLowCardinality(pop), assumeNotNull(ottfb), toUInt8(1)), is_shield) AS shields "
            "FROM base GROUP BY req_id HAVING notEmpty(edges)), "
            "joined AS ("
            "SELECT e.1 AS edge_pop, if(s.3 = 0, 'Direct to Origin', s.1) AS shield_pop, "
            f"(e.2 - if(s.3 = 0, 0.0, s.2)) / 1000.0 AS transit_ms{e_sw_proj}, e.3 AS is_w "
            "FROM grp ARRAY JOIN edges AS e "
            "ARRAY JOIN if(empty(shields), [(CAST('', 'LowCardinality(String)'), CAST(0.0, 'Float64'), toUInt8(0))], shields) AS s) "
            "SELECT edge_pop, shield_pop, quantileIf(0.50)(transit_ms, is_w) AS w_p50, "
            f"quantileIf(0.50)(transit_ms, NOT is_w) AS b_p50, {w_cnt_expr} AS w_cnt "
            "FROM joined GROUP BY edge_pop, shield_pop "
            "HAVING w_cnt >= 5 AND w_p50 > b_p50 * 1.5 ORDER BY (w_p50 / nullIf(b_p50, 0)) DESC LIMIT 20"
        )
        return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)
    if insight_id == "stale_browser_version":
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
        ip_col = _column_expr("ip", target)
        weighted = weight_counts and not constant_sample_weight
        sw_expr = sample_weight_inline
        w_reqs_expr = (
            f"sumIf({sw_expr}, event_timestamp >= {{window_start:DateTime64(3)}}){w_scale}"
            if weighted
            else f"countIf(event_timestamp >= {{window_start:DateTime64(3)}}){w_scale}"
        )
        separate_guard = not weighted and not constant_sample_weight
        guard_select = (
            f"sumIf({sw_expr}, event_timestamp >= {{window_start:DateTime64(3)}}){w_scale} AS w_guard_reqs, "
            if separate_guard
            else ""
        )
        guard_having = "w_guard_reqs" if separate_guard else "w_reqs"
        b_reqs_expr = (
            f"sumIf({sw_expr}, event_timestamp < {{window_start:DateTime64(3)}}){b_scale}"
            if weighted
            else f"countIf(event_timestamp < {{window_start:DateTime64(3)}}){b_scale}"
        )
        fence_where = f" WHERE {batch_fence}" if batch_fence else ""
        if not include_ips:
            ua_col = _column_expr("ua", target)
            ua_w_reqs = (
                f"sumIf({sw_expr}, event_timestamp >= {{window_start:DateTime64(3)}})"
                if weighted
                else "countIf(event_timestamp >= {window_start:DateTime64(3)})"
            )
            ua_guard_sel = (
                f"sumIf({sw_expr}, event_timestamp >= {{window_start:DateTime64(3)}}) AS _ua_w_guard, "
                if separate_guard
                else ""
            )
            ua_b_reqs = (
                f"sumIf({sw_expr}, event_timestamp < {{window_start:DateTime64(3)}})"
                if weighted
                else "countIf(event_timestamp < {window_start:DateTime64(3)})"
            )
            cv_guard_sel = f"sum(_ua_w_guard){w_scale} AS w_guard_reqs, " if separate_guard else ""
            sql = (
                "/* insight:stale_browser_version */ WITH by_ua AS ("
                f"SELECT {ua_col} AS ua, {ua_w_reqs} AS _ua_w_reqs, {ua_guard_sel}"
                f"{ua_b_reqs} AS _ua_b_reqs "
                f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
                f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} "
                f"AND {ua_col} != '' AND positionCaseInsensitive({ua_col}, 'chrome') > 0 "
                f"AND NOT multiSearchAnyCaseInsensitive({ua_col}, ['bot', 'crawler', 'spider'])"
                f"{fence_where} GROUP BY ua), "
                "by_cv AS ("
                rf"SELECT extract(ua, 'Chrome/([0-9]+)\.') AS cv, "
                f"sum(_ua_w_reqs){w_scale} AS w_reqs, {cv_guard_sel}sum(_ua_b_reqs){b_scale} AS b_reqs "
                "FROM by_ua "
                f"GROUP BY cv HAVING cv != '' AND toInt32OrZero(cv) < 131 AND {guard_having} >= 500) "
                "SELECT concat('Chrome ', cv) AS label, w_reqs, toUInt64(0) AS w_ips, "
                "w_reqs * 1.0 / greatest(b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64}, 1.0) AS surge_ratio "
                "FROM by_cv WHERE w_reqs > b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2.5 "
                "ORDER BY surge_ratio DESC LIMIT 10"
            )
            return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)
        sql = (
            "/* insight:stale_browser_version */ WITH by_cv AS ("
            f"SELECT _chrome_ver AS cv, {w_reqs_expr} AS w_reqs, {guard_select}"
            f"uniqCombinedIf({ip_col}, event_timestamp >= {{window_start:DateTime64(3)}}) AS w_ips, "
            f"{b_reqs_expr} AS b_reqs "
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {lower} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} AND ({prewhere_sql})"
            f"{fence_where} GROUP BY cv HAVING {guard_having} >= 500) "
            "SELECT concat('Chrome ', cv) AS label, w_reqs, w_ips, "
            "w_reqs * 1.0 / greatest(b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64}, 1.0) AS surge_ratio "
            "FROM by_cv WHERE w_reqs > b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2.5 "
            "ORDER BY surge_ratio DESC LIMIT 10"
        )
        return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)
    sql = (
        f"/* insight:{insight_id} */ WITH {lead_cte}base AS (SELECT {projection}{extra_base_cols} "
        f"{from_clause}) {body_sql}"
    )
    if constant_sample_weight:
        sql = sql.replace(f"sum({sample_weight_inline})", "count()")
    sql = sql.replace("__B_SCALE__", b_scale).replace("__W_SCALE__", w_scale).replace("__W_SAMPLE__", w_only_sample)
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def shield_has_rows_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    """Upper-bound probe for shield rows in the sampled range; omits publication_state for QCC caching."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    shield_pred = "`_cf_edge` = 0" if is_v2 else "custom_fields['edge'] IN ('0', 'false', 'False', 'FALSE')"
    eff_b_plan = baseline_sample_plan
    b_stride = 1 if eff_b_plan is not None else baseline_sample_stride(baseline_hours)
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    time_sample = build_pk_time_sample_clause(
        b_stride=b_stride,
        w_stride=w_stride,
        window_only=False,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        baseline_sample_plan=eff_b_plan,
    )
    sql = (
        "/* insight:shield_has_rows */ "
        f"SELECT count() AS has_shield FROM (SELECT 1 FROM {target} PREWHERE {shield_pred} "
        "WHERE service_id={service_id:String} AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} LIMIT 1)"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def stale_browser_version_ips_sql(
    chrome_versions: Sequence[str],
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
) -> str:
    """Phase 2: window-only distinct IPs for stale Chrome versions surviving Phase 1."""
    target = request_facts_read_table() if table is None else table
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    ip_col = _column_expr("ip", target)
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    cv_list = ", ".join(clickhouse_string_literal(cv) for cv in chrome_versions)
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    sql = (
        "/* insight:stale_browser_version_ips */ "
        f"SELECT _chrome_ver AS cv, uniqCombined({ip_col}) AS w_ips "
        f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
        f"AND ({_STALE_CHROME_WIN_FILTER}) AND _chrome_ver IN ({cv_list})"
        f"{fence_where} GROUP BY cv"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


_LOW_AND_SLOW_JSON_MAX_WIRE_BYTES = 65536
_STR_IN_MAX_WIRE_BYTES = 61_440  # 60 KiB per param_* field (under 128 KiB http_max_field_value_size)


def _v2_format_non_null_ip_sql(expr: str) -> str:
    return r"replaceRegexpOne(IPv6NumToString(" + expr + r"), '^::ffff:([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$', '\1')"


def _chunked_ip_json_array_sql(
    values: Sequence[str],
    prefix: str,
    params: dict[str, Any] | None,
    *,
    ch_type: str,
    max_wire_bytes: int = _LOW_AND_SLOW_JSON_MAX_WIRE_BYTES,
) -> str:
    chunks: list[list[str]] = []
    chunk: list[str] = []
    chunk_wire = 2
    for val in values:
        item_wire = len(_parameter(json_compat.dumps(val).decode("utf-8")).encode("utf-8"))
        sep = 1 if chunk else 0
        if chunk and chunk_wire + sep + item_wire > max_wire_bytes:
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
        if params is not None:
            params[pname] = json_compat.dumps(ch).decode("utf-8")
        exprs.append(f"JSONExtract({{{pname}:String}}, 'Array({ch_type})')")
    return exprs[0] if len(exprs) == 1 else f"arrayConcat({', '.join(exprs)})"


def _str_in_sql(
    values: Sequence[str],
    prefix: str,
    params: dict[str, Any] | None,
    *,
    literal_cap: int = 256,
) -> str:
    if len(values) <= literal_cap:
        return f"({', '.join(clickhouse_string_literal(v) for v in values)})"
    return _chunked_ip_json_array_sql(values, prefix, params, ch_type="String", max_wire_bytes=_STR_IN_MAX_WIRE_BYTES)


def low_and_slow_ip_in_clause(
    values: Sequence[str],
    prefix: str,
    candidate_params: dict[str, Any] | None,
    *,
    is_v2: bool = False,
) -> str:
    """Build a constant-Set ``client_ip IN ...`` predicate using ``Array(IPv6)`` on v2."""
    if not values:
        return "0 = 1"
    if not is_v2:
        return f"client_ip IN {_chunked_ip_json_array_sql(values, prefix, candidate_params, ch_type='String')}"
    normalized: list[str] = []
    for raw in values:
        try:
            addr = ipaddress.ip_address(raw)
        except ValueError:
            continue
        if isinstance(addr, ipaddress.IPv4Address):
            normalized.append(f"::ffff:{addr}")
        elif addr.ipv4_mapped is not None:
            normalized.append(f"::ffff:{addr.ipv4_mapped}")
        else:
            normalized.append(str(addr))
    if not normalized:
        return "0 = 1"
    return f"client_ip IN {_chunked_ip_json_array_sql(normalized, prefix, candidate_params, ch_type='IPv6')}"


def low_and_slow_candidates_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    row_sample_stride: int = 1,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    table: str | None = None,
    has_url_is_probe: bool = False,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    est_window_rows: float | None = None,
) -> str:
    """Phase 1: window-only candidate IPs meeting hit and time-span floors without reading ``url``."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    ip_col = "assumeNotNull(client_ip)" if is_v2 else _column_expr("ip", target)
    ip_non_empty = "isNotNull(client_ip)" if is_v2 else "client_ip != ''"
    probe_col_pre = f" AND {_URL_IS_PROBE_PREWHERE}" if is_v2 and has_url_is_probe else ""
    ls_sub_clause = _orphaned_deep_crawl_subwindow_clause(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        est_window_rows=est_window_rows,
    )
    entity_sample = f" AND cityHash64({ip_col}) % {max(1, row_sample_stride)} = 0" if row_sample_stride > 1 else ""
    weighted = weight_counts and not constant_sample_weight
    hits_expr = f"sum({_sample_weight_sql(target)})" if weighted else "count()"
    if is_v2:
        sql = (
            "/* insight:low_and_slow_candidates */ "
            f"SELECT {_v2_format_non_null_ip_sql('_ip')} AS ip FROM ("
            f"SELECT {ip_col} AS _ip FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{ls_sub_clause}"
            f"{probe_col_pre} AND {ip_non_empty}{entity_sample}{fence_where} "
            f"GROUP BY _ip HAVING {hits_expr} >= 5 "
            "AND toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp))) >= 600 "
            f"LIMIT {_LOW_AND_SLOW_CANDIDATE_LIMIT + 1})"
        )
    else:
        sql = (
            "/* insight:low_and_slow_candidates */ "
            f"SELECT {ip_col} AS ip FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{ls_sub_clause}"
            f"{probe_col_pre} AND {ip_non_empty}{entity_sample}{fence_where} "
            f"GROUP BY ip HAVING {hits_expr} >= 5 "
            "AND toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp))) >= 600 "
            f"LIMIT {_LOW_AND_SLOW_CANDIDATE_LIMIT + 1}"
        )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def low_and_slow_sql(
    ip_in_sql: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    row_sample_stride: int = 1,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    table: str | None = None,
    has_url_is_probe: bool = False,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    est_window_rows: float | None = None,
) -> str:
    """Phase 2: probe-filtered low-and-slow scan restricted to candidate IPs."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    ip_col = "assumeNotNull(client_ip)" if is_v2 else _column_expr("ip", target)
    url_col = _column_expr("url", target)
    probe_col_pre = f" AND {_URL_IS_PROBE_PREWHERE}" if is_v2 and has_url_is_probe else ""
    ls_sub_clause = _orphaned_deep_crawl_subwindow_clause(
        row_sample_stride=row_sample_stride,
        window_start=window_start,
        window_end=window_end,
        est_window_rows=est_window_rows,
    )
    probe_where = f" WHERE ({_PROBE_PREWHERE}) AND {batch_fence}" if batch_fence else f" WHERE ({_PROBE_PREWHERE})"
    entity_sample = f" AND cityHash64({ip_col}) % {max(1, row_sample_stride)} = 0" if row_sample_stride > 1 else ""
    weighted = weight_counts and not constant_sample_weight
    weight_proj = f", {_sample_weight_sql(target)} AS _sample_weight" if weighted else ""
    hits_expr = "sum(_sample_weight)" if weighted else "count()"
    span_expr = "toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp)))"
    if is_v2:
        sql = (
            "/* insight:low_and_slow */ WITH base AS ("
            f"SELECT {ip_col} AS _ip, {url_col} AS url, event_timestamp{weight_proj} "
            f"FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{ls_sub_clause}"
            f"{probe_col_pre} AND isNotNull(client_ip) AND {ip_in_sql}{entity_sample}{probe_where}) "
            f"SELECT {_v2_format_non_null_ip_sql('_ip')} AS ip, hits, distinct_paths, span_s, rps FROM ("
            f"SELECT _ip, {hits_expr} AS hits, uniqCombined(url) AS distinct_paths, "
            f"{span_expr} AS span_s, round({hits_expr} * 1.0 / nullIf({span_expr}, 0), 5) AS rps "
            "FROM base GROUP BY _ip "
            f"HAVING hits >= 5 AND distinct_paths >= 3 AND span_s >= 600 AND {hits_expr} * 1.0 / nullIf(span_s, 0) < 0.2 "
            "ORDER BY distinct_paths DESC, span_s DESC LIMIT 15) "
            "ORDER BY distinct_paths DESC, span_s DESC"
        )
    else:
        sql = (
            "/* insight:low_and_slow */ WITH base AS ("
            f"SELECT {ip_col} AS ip, {url_col} AS url, event_timestamp{weight_proj} "
            f"FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{ls_sub_clause}"
            f"{probe_col_pre} AND {ip_in_sql}{entity_sample}{probe_where}) "
            f"SELECT ip, {hits_expr} AS hits, uniqCombined(url) AS distinct_paths, "
            f"{span_expr} AS span_s, round({hits_expr} * 1.0 / nullIf({span_expr}, 0), 5) AS rps "
            "FROM base GROUP BY ip "
            f"HAVING hits >= 5 AND distinct_paths >= 3 AND span_s >= 600 AND {hits_expr} * 1.0 / nullIf(span_s, 0) < 0.2 "
            "ORDER BY distinct_paths DESC, span_s DESC LIMIT 15"
        )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def ddos_detection_events_buckets_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    table: str | None = None,
) -> str:
    """Phase 1: distinct 5-minute window buckets containing at least one DDoS-flagged request."""
    target = request_facts_read_table() if table is None else table
    scope = " AND ".join(visible_fact_clauses("request", table=target))
    ddos_pred = (
        "`_cf_ddos_detected` = 1"
        if target == REQUEST_FACTS_V2_TABLE
        else "custom_fields['ddos_detected'] IN ('1', 'true', 'True', 'TRUE')"
    )
    sql = (
        "/* insight:ddos_detection_events_buckets */ "
        "SELECT DISTINCT toUInt64(toUnixTimestamp(toStartOfFiveMinutes(event_timestamp))) AS bucket_epoch "
        f"FROM {target} PREWHERE {ddos_pred} WHERE {scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        "AND event_timestamp < {window_end:DateTime64(3)}"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def new_probe_urls_window_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    table: str | None = None,
    has_url_is_probe: bool = False,
) -> str:
    """Phase 1: distinct probe-matching URLs in the evaluation window only."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    w_stride = max(1, row_sample_stride)
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    use_url_probe_col = is_v2 and has_url_is_probe
    lead_prewhere = _URL_IS_PROBE_PREWHERE if use_url_probe_col else _PROBE_PREWHERE
    lead_probe_where = f" AND ({_PROBE_PREWHERE})" if use_url_probe_col else ""
    fence_prefix = f"{batch_fence} AND " if batch_fence else ""
    sql = (
        "/* insight:new_probe_urls_window */ "
        f"SELECT DISTINCT url FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
        f"AND {lead_prewhere} "
        f"WHERE {fence_prefix}url != ''{lead_probe_where} AND match(url, {{probe_regex:String}})"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def new_probe_urls_prior_sql(
    candidate_urls_sql: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    table: str | None = None,
    has_url_is_probe: bool = False,
) -> str:
    """Phase 2: subset of candidate probe URLs seen in the 2 hours preceding the window."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    probe_col_pre = f" AND {_URL_IS_PROBE_PREWHERE}" if is_v2 and has_url_is_probe else ""
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    sql = (
        "/* insight:new_probe_urls_prior */ "
        f"SELECT DISTINCT url FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= greatest({baseline_start:DateTime64(3)}, {window_start:DateTime64(3)} - INTERVAL 2 HOUR) "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{probe_col_pre} "
        f"AND url IN {candidate_urls_sql}{where_sql}"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def _crawler_sample_params(
    *,
    baseline_hours: float,
    window_hours: float,
    baseline_start: datetime | None,
    window_start: datetime | None,
    window_end: datetime | None,
    row_sample_stride: int,
    row_sample_exact: bool,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> tuple[str, str, str, str]:
    if baseline_sample_plan is not None:
        b_stride = 1
        b_scale = format_sample_weight_scale(baseline_sample_plan[1])
    else:
        b_stride = baseline_sample_stride(baseline_hours)
        b_scale = f" * {b_stride}" if b_stride > 1 else ""
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    time_sample = build_pk_time_sample_clause(
        b_stride=b_stride,
        w_stride=w_stride,
        window_only=False,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        baseline_sample_plan=baseline_sample_plan,
    )
    return b_scale, w_scale, w_only_sample, time_sample


def crawler_disparity_candidates_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
) -> str:
    """Phase 1: window-only bot stems meeting the crawl floor, without reading referer, IP, or bytes."""
    target = request_facts_read_table() if table is None else table
    ua_col = _column_expr("ua", target)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    _, w_scale, w_only_sample, _ = _crawler_sample_params(
        baseline_hours=0.0,
        window_hours=window_hours,
        baseline_start=None,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
        row_sample_exact=row_sample_exact,
    )
    weighted = weight_counts and not constant_sample_weight
    if weighted:
        distinct_ua_sql = (
            "SELECT _ua, sum(_sample_weight) AS _ua_cnt FROM ("
            f"SELECT {ua_col} AS _ua, {_sample_weight_sql(target)} AS _sample_weight "
            f"FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
            f"AND {ua_col} != ''{fence_where}) GROUP BY _ua"
        )
    else:
        distinct_ua_sql = (
            f"SELECT {ua_col} AS _ua, count() AS _ua_cnt "
            f"FROM {target} PREWHERE {pk_scope} "
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample} "
            f"AND {ua_col} != ''{fence_where} GROUP BY _ua"
        )
    sql = (
        "/* insight:crawler_disparity_candidates */ "
        f"SELECT bot_stem, sum(_ua_cnt){w_scale} AS w_crawls FROM ("
        f"SELECT _ua_cnt, toLowCardinality({_BOT_STEM}) AS bot_stem FROM ("
        f"SELECT _ua_cnt, extract(lower(_ua), {_CRAWLER_TOKEN}) AS raw_tok FROM ("
        f"{distinct_ua_sql}"
        f") WHERE multiSearchAnyCaseInsensitive(_ua, {_CRAWLER_UA_NEEDLES})"
        ") WHERE raw_tok != '') WHERE bot_stem != '' GROUP BY bot_stem HAVING w_crawls >= 50"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def crawler_disparity_bots_sql(
    bot_in_sql: str,
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    """Phase 2a: window and baseline crawl counts, bytes, raw token, and UA domain for candidate bots."""
    target = request_facts_read_table() if table is None else table
    ua_col = _column_expr("ua", target)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    b_scale, w_scale, _, time_sample = _crawler_sample_params(
        baseline_hours=baseline_hours,
        window_hours=window_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
        row_sample_exact=row_sample_exact,
        baseline_sample_plan=baseline_sample_plan,
    )
    weighted = weight_counts and not constant_sample_weight
    sw_proj = f", {_sample_weight_sql(target)} AS _sample_weight" if weighted else ""
    sw_keep = ", _sample_weight" if weighted else ""
    w_cnt_expr = "sumIf(_sample_weight, is_w)" if weighted else "countIf(is_w)"
    b_cnt_expr = "sumIf(_sample_weight, NOT is_w)" if weighted else "countIf(NOT is_w)"
    if target == REQUEST_FACTS_V2_TABLE:
        bot_rb = "ifNull(toInt64(`_cf_resp_bytes`), toInt64(0))"
    else:
        rb_raw = "custom_fields['resp_bytes']"
        bot_rb = f"if({rb_raw} != '', coalesce(toInt64OrNull({rb_raw}), toInt64(0)), toInt64(0))"
    fence_where = f"{batch_fence} AND " if batch_fence else ""
    sql = (
        "/* insight:crawler_disparity_bots */ "
        "SELECT bot_stem, minIf(raw_tok, raw_tok != '') AS raw_tok, max(ua_dom) AS ua_dom, "
        f"{w_cnt_expr}{w_scale} AS w_crawls, {b_cnt_expr}{b_scale} AS b_crawls, "
        f"sumIf(bot_resp_bytes, is_w){w_scale} AS w_bytes, "
        f"sumIf(bot_resp_bytes, NOT is_w){b_scale} AS b_bytes FROM ("
        f"SELECT raw_tok, ua_dom, toLowCardinality({_BOT_STEM}) AS bot_stem, bot_resp_bytes, is_w{sw_keep} FROM ("
        f"SELECT lower({ua_col}) AS ua_lower, "
        f"extract(ua_lower, {_CRAWLER_TOKEN}) AS raw_tok, "
        "if(position(ua_lower, 'http') > 0, extract(ua_lower, 'https?://(?:www\\\\.)?([^/.:;[:space:])]+)'), '') AS ua_dom, "
        f"{bot_rb} AS bot_resp_bytes, "
        f"event_timestamp >= {{window_start:DateTime64(3)}} AS is_w{sw_proj} "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} "
        f"AND {ua_col} != '' AND multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES})"
        f" WHERE {fence_where}raw_tok != '') WHERE {bot_in_sql}) GROUP BY bot_stem HAVING w_crawls >= 50"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def _baseline_only_sample_clause(
    *,
    baseline_hours: float,
    baseline_start: datetime | None,
    window_start: datetime | None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    if baseline_sample_plan is not None:
        b_plan_windows = list(baseline_sample_plan[0])
        return f" AND {_pk_range_or_expr(b_plan_windows)}" if b_plan_windows else ""
    b_stride = baseline_sample_stride(baseline_hours)
    if b_stride <= 1:
        return ""
    if baseline_start is not None and window_start is not None:
        b_windows = _pk_range_windows(to_utc_epoch_s(baseline_start), to_utc_epoch_s(window_start), b_stride)
        return f" AND {_pk_range_or_expr(b_windows)}" if b_windows else ""
    return f" AND intDiv(toUnixTimestamp(event_timestamp), 300) % {b_stride} = 0"


def _crawler_ref_stem_exprs(
    *,
    cand_bots_arr: str,
    cand_cons_arr: str,
    cand_doms_arr: str,
    cand_doms_non_empty_arr: str | None = None,
    cand_cons_ge3_arr: str | None = None,
    cand_bots_ge3_arr: str | None = None,
    cand_bots_ge3_max_len_sql: str | None = None,
    cand_bots_ge3_concat_sql: str | None = None,
) -> tuple[str, str, str, str, str]:
    with_defs: list[str] = []

    def _hoist_cand_arg(expr: str, alias: str) -> str:
        if "JSONExtract(" in expr:
            with_defs.append(f"{expr} AS {alias}")
            return alias
        return expr

    bots_ref = _hoist_cand_arg(cand_bots_arr, "_cd_bots")
    cons_ref = _hoist_cand_arg(cand_cons_arr, "_cd_cons")
    doms_ref = _hoist_cand_arg(cand_doms_arr, "_cd_doms")
    doms_ne_ref = _hoist_cand_arg(cand_doms_non_empty_arr, "_cd_doms_ne") if cand_doms_non_empty_arr else None
    cons_ge3_ref = (
        _hoist_cand_arg(cand_cons_ge3_arr, "_cd_cons3")
        if cand_cons_ge3_arr and cand_cons_ge3_arr.strip() != "[]"
        else None
    )
    bots_ge3_ref = (
        _hoist_cand_arg(cand_bots_ge3_arr, "_cd_bots3")
        if cand_bots_ge3_arr and cand_bots_ge3_arr.strip() != "[]"
        else None
    )

    clauses = [f"ref_stem IN {bots_ref}"]
    if doms_ne_ref:
        clauses.append(f"ref_stem IN {doms_ne_ref}")
    ge3: list[str] = []
    if cons_ge3_ref:
        ge3.append(f"translate(ref_stem, 'aeiou', '') IN {cons_ge3_ref}")
    if bots_ge3_ref:
        max_len_expr = (
            cand_bots_ge3_max_len_sql
            if cand_bots_ge3_max_len_sql is not None
            else f"arrayMax(arrayMap(bs -> length(bs), {bots_ge3_ref}))"
        )
        concat_expr = (
            cand_bots_ge3_concat_sql
            if cand_bots_ge3_concat_sql is not None
            else f"arrayStringConcat({bots_ge3_ref}, char(0))"
        )
        ge3.append(
            f"(multiSearchAny(ref_stem, {bots_ge3_ref}) "
            f"OR (length(ref_stem) <= {max_len_expr} "
            f"AND if(position(ref_stem, char(0)) = 0, "
            f"position({concat_expr}, ref_stem) > 0, "
            f"arrayExists(bs -> position(bs, ref_stem) > 0, {bots_ge3_ref}))))"
        )
    if ge3:
        clauses.append(f"(length(ref_stem) >= 3 AND ({' OR '.join(ge3)}))")
    with_prefix = f"WITH {', '.join(with_defs)} " if with_defs else ""
    return with_prefix, bots_ref, cons_ref, doms_ref, " OR ".join(clauses)


def crawler_disparity_referral_matches_sql(
    *,
    cand_bots_arr: str,
    cand_cons_arr: str,
    cand_doms_arr: str,
    cand_doms_non_empty_arr: str | None = None,
    cand_cons_ge3_arr: str | None = None,
    cand_bots_ge3_arr: str | None = None,
    cand_bots_ge3_max_len_sql: str | None = None,
    cand_bots_ge3_concat_sql: str | None = None,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    phase: Literal["both", "window", "baseline"] = "both",
    filter_clause: str = "",
    limit: int = 2001,
) -> str:
    """Pre-query distinct matching referer and referral-UA values without reading ``client_ip``."""
    target = request_facts_read_table() if table is None else table
    ua_col = _column_expr("ua", target)
    ref_col = _column_expr("referer", target)
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    _, _, w_only_sample, time_sample = _crawler_sample_params(
        baseline_hours=baseline_hours,
        window_hours=window_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
        row_sample_exact=row_sample_exact,
        baseline_sample_plan=baseline_sample_plan,
    )
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    if phase == "window":
        time_bounds = (
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample}{filter_pred} "
        )
    elif phase == "baseline":
        b_only_sample = _baseline_only_sample_clause(
            baseline_hours=baseline_hours,
            baseline_start=baseline_start,
            window_start=window_start,
            baseline_sample_plan=baseline_sample_plan,
        )
        time_bounds = (
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_only_sample}{filter_pred} "
        )
    else:
        time_bounds = (
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{filter_pred} "
        )
    with_prefix, _, _, _, match_ref_stem = _crawler_ref_stem_exprs(
        cand_bots_arr=cand_bots_arr,
        cand_cons_arr=cand_cons_arr,
        cand_doms_arr=cand_doms_arr,
        cand_doms_non_empty_arr=cand_doms_non_empty_arr,
        cand_cons_ge3_arr=cand_cons_ge3_arr,
        cand_bots_ge3_arr=cand_bots_ge3_arr,
        cand_bots_ge3_max_len_sql=cand_bots_ge3_max_len_sql,
        cand_bots_ge3_concat_sql=cand_bots_ge3_concat_sql,
    )
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    ref_arm = (
        f"SELECT _k, val FROM ({with_prefix}SELECT 'ref' AS _k, val FROM ("
        "SELECT val, toLowCardinality(substringIndex(domainWithoutWWW(lower(domain(val))), '.', 1)) AS ref_stem "
        f"FROM (SELECT DISTINCT {ref_col} AS val FROM {target} PREWHERE {pk_scope} "
        f"{time_bounds}AND {ref_col} != '' AND {ref_col} != '-'{fence_where})) "
        f"WHERE ref_stem != '' AND ({match_ref_stem}) LIMIT {int(limit)})"
    )
    ua_arm = (
        f"SELECT _k, val FROM ({with_prefix}SELECT 'ua' AS _k, val FROM ("
        "SELECT val, toLowCardinality(lower(extract(val, '(?i)([a-z0-9]+)-(?:user|externalfetcher)'))) AS ref_stem "
        f"FROM (SELECT DISTINCT {ua_col} AS val FROM {target} PREWHERE {pk_scope} "
        f"{time_bounds}AND {ua_col} != '' "
        f"AND multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher']) "
        f"AND NOT multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES}){fence_where})) "
        f"WHERE ref_stem != '' AND ({match_ref_stem}) LIMIT {int(limit)})"
    )
    sql = f"/* insight:crawler_disparity_referral_matches */ {ref_arm} UNION ALL {ua_arm}"
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def crawler_disparity_referrals_sql(
    *,
    cand_bots_arr: str,
    cand_cons_arr: str,
    cand_doms_arr: str,
    cand_doms_non_empty_arr: str | None = None,
    cand_cons_ge3_arr: str | None = None,
    cand_bots_ge3_arr: str | None = None,
    cand_bots_ge3_max_len_sql: str | None = None,
    cand_bots_ge3_concat_sql: str | None = None,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    phase: Literal["both", "window", "baseline"] = "both",
    match_refs_sql: str | None = None,
    match_uas_sql: str | None = None,
    filter_clause: str = "",
) -> str:
    """Phase 2b: unique referral IPs only for ``ref_stem`` values matching candidate bots."""
    target = request_facts_read_table() if table is None else table
    ua_col = _column_expr("ua", target)
    ref_col = _column_expr("referer", target)
    ip_col = "assumeNotNull(client_ip)" if target == REQUEST_FACTS_V2_TABLE else _column_expr("ip", target)
    ip_non_empty = "isNotNull(client_ip)" if target == REQUEST_FACTS_V2_TABLE else "client_ip != ''"
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    _, _, w_only_sample, time_sample = _crawler_sample_params(
        baseline_hours=baseline_hours,
        window_hours=window_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        row_sample_stride=row_sample_stride,
        row_sample_exact=row_sample_exact,
        baseline_sample_plan=baseline_sample_plan,
    )
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    if phase == "window":
        marker = "/* insight:crawler_disparity_referrals */"
        time_bounds = (
            "AND event_timestamp >= {window_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample}{filter_pred} "
        )
        outer_aggs = "uniqCombinedMerge(ip_state) AS w_referrals, toUInt64(0) AS b_referrals "
        inner_group = "GROUP BY ref_stem"
    elif phase == "baseline":
        marker = "/* insight:crawler_disparity_referrals_baseline */"
        b_only_sample = _baseline_only_sample_clause(
            baseline_hours=baseline_hours,
            baseline_start=baseline_start,
            window_start=window_start,
            baseline_sample_plan=baseline_sample_plan,
        )
        time_bounds = (
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_only_sample}{filter_pred} "
        )
        outer_aggs = "toUInt64(0) AS w_referrals, uniqCombinedMerge(ip_state) AS b_referrals "
        inner_group = "GROUP BY ref_stem"
    else:
        marker = "/* insight:crawler_disparity_referrals */"
        time_bounds = (
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample}{filter_pred} "
        )
        outer_aggs = (
            "uniqCombinedMergeIf(ip_state, is_w) AS w_referrals, "
            "uniqCombinedMergeIf(ip_state, NOT is_w) AS b_referrals "
        )
        inner_group = "GROUP BY ref_stem, is_w"

    with_prefix, bots_ref, cons_ref, doms_ref, match_ref_stem = _crawler_ref_stem_exprs(
        cand_bots_arr=cand_bots_arr,
        cand_cons_arr=cand_cons_arr,
        cand_doms_arr=cand_doms_arr,
        cand_doms_non_empty_arr=cand_doms_non_empty_arr,
        cand_cons_ge3_arr=cand_cons_ge3_arr,
        cand_bots_ge3_arr=cand_bots_ge3_arr,
        cand_bots_ge3_max_len_sql=cand_bots_ge3_max_len_sql,
        cand_bots_ge3_concat_sql=cand_bots_ge3_concat_sql,
    )
    main_where_parts = [ip_non_empty]
    if batch_fence:
        main_where_parts.append(batch_fence)
    if match_refs_sql and match_uas_sql:
        extra_pre = f"AND ({ref_col} IN {match_refs_sql} OR {ua_col} IN {match_uas_sql}) AND {ua_col} != '' "
    elif match_refs_sql:
        extra_pre = f"AND {ref_col} IN {match_refs_sql} "
        main_where_parts.append(f"{ua_col} != ''")
    elif match_uas_sql:
        extra_pre = f"AND {ua_col} IN {match_uas_sql} AND {ua_col} != '' "
    else:
        extra_pre = f"AND {ua_col} != '' "
    main_where_parts.append(
        f"(({ref_col} != '' AND {ref_col} != '-') "
        f"OR multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher']))"
    )
    main_where_parts.append(f"NOT multiSearchAnyCaseInsensitive({ua_col}, {_CRAWLER_UA_NEEDLES})")
    main_where = " AND ".join(main_where_parts)
    inner_is_w_b = "event_timestamp >= {window_start:DateTime64(3)} AS is_w, " if phase == "both" else ""
    inner_is_w_keep = "is_w, " if phase == "both" else ""
    sql = (
        f"{marker} {with_prefix}"
        "SELECT b.1 AS bot_stem, "
        f"{outer_aggs}"
        "FROM ("
        f"SELECT ref_stem, {inner_is_w_keep}uniqCombinedState({ip_col}) AS ip_state "
        "FROM ("
        f"SELECT client_ip, {inner_is_w_keep}"
        "if(_ua_stem != '', _ua_stem, _ref_dom) AS ref_stem "
        "FROM ("
        f"SELECT client_ip, {inner_is_w_b}"
        f"toLowCardinality(if(multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher']), "
        f"lower(extract({ua_col}, '(?i)([a-z0-9]+)-(?:user|externalfetcher)')), '')) AS _ua_stem, "
        f"toLowCardinality(substringIndex(domainWithoutWWW(lower(domain({ref_col}))), '.', 1)) AS _ref_dom "
        f"FROM {target} PREWHERE {pk_scope} "
        f"{time_bounds}{extra_pre}"
        f"WHERE {main_where})) "
        f"WHERE ref_stem != '' AND ({match_ref_stem}) "
        f"{inner_group}) "
        f"ARRAY JOIN arrayZip({bots_ref}, {cons_ref}, {doms_ref}) AS b "
        "WHERE b.1 = ref_stem "
        "OR (length(b.2) >= 3 AND b.2 = translate(ref_stem, 'aeiou', '')) "
        "OR (length(b.1) >= 3 AND length(ref_stem) >= 3 AND (position(ref_stem, b.1) > 0 OR position(b.1, ref_stem) > 0)) "
        "OR (b.3 != '' AND b.3 = ref_stem) "
        "GROUP BY bot_stem"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def crawler_disparity_site_total_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    window_hours: float = 0.0,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str:
    """Window egress byte total used only when ``crawler_disparity`` returns candidate rows."""
    del baseline_sample_plan
    target = request_facts_read_table() if table is None else table
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    resp_bytes_expr = (
        "ifNull(toInt64(`_cf_resp_bytes`), toInt64(0))"
        if target == REQUEST_FACTS_V2_TABLE
        else "toInt64OrZero(custom_fields['resp_bytes'])"
    )
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    where_sql = f" WHERE {batch_fence}" if batch_fence else ""
    sql = (
        "/* insight:crawler_disparity_site_totals */ "
        f"SELECT greatest(sum({resp_bytes_expr}){w_scale}, 1) AS site_resp_total "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {window_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample}{where_sql}"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def fused_fastly_error_and_rfd_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    filter_clause: str = "",
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    table: str | None = None,
) -> str:
    """Single-pass fusion of ``fastly_error_spike`` and ``residential_fingerprint_dispersion``."""
    target = request_facts_read_table() if table is None else table
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    weighted = weight_counts and not constant_sample_weight
    sw_select = f"{_sample_weight_sql(target)} AS _sw, " if weighted else ""
    fe_w_expr = "sumIf(_sw, _is_fe AND is_w)" if weighted else "countIf(_is_fe AND is_w)"
    fe_b_expr = "sumIf(_sw, _is_fe AND is_b)" if weighted else "countIf(_is_fe AND is_b)"
    rfd_w_reqs_expr = "sumIf(_sw, _is_rfd AND is_w)" if weighted else "countIf(_is_rfd AND is_w)"
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    fe_limit = insight_result_limit("fastly_error_spike")
    sql = (
        "SELECT _q, _r FROM ("
        "SELECT "
        "if(_g_fe = 0, 'fastly_error_spike', 'residential_fingerprint_dispersion') AS _q, "
        "if(_g_fe = 0, "
        "formatRow('JSONEachRow', _fe_k AS fastly_error, _fe_w AS w_cnt, _fe_b AS b_cnt), "
        "formatRow('JSONEachRow', _rfd_k AS label, _rfd_w_ips AS w_ips, _rfd_w_asns AS w_asns, "
        "_rfd_w_reqs AS w_requests, _rfd_b_ips AS b_ips, _rfd_ratio AS asn_expansion_ratio)"
        ") AS _r, "
        "row_number() OVER (PARTITION BY _g_fe ORDER BY if(_g_fe = 0, toFloat64(_fe_w), _rfd_ratio) DESC) AS _rn "
        "FROM ("
        "SELECT "
        "grouping(_fe_k) AS _g_fe, _fe_k, _rfd_k, "
        f"{fe_w_expr} AS _fe_w, {fe_b_expr} AS _fe_b, "
        "uniqExactIf(_ip, _is_rfd AND is_w) AS _rfd_w_ips, "
        "uniqExactIf(_asn, _is_rfd AND is_w) AS _rfd_w_asns, "
        f"{rfd_w_reqs_expr} AS _rfd_w_reqs, "
        "uniqExactIf(_ip, _is_rfd AND is_b) AS _rfd_b_ips, "
        "uniqExactIf(_asn, _is_rfd AND is_w) * 1.0 / greatest(toFloat64(uniqExactIf(_asn, _is_rfd AND is_b)), 1.0) "
        "AS _rfd_ratio "
        "FROM ("
        "SELECT "
        f"{_column_expr('ip', target)} AS _ip, "
        f"{_column_expr('asn', target)} AS _asn, "
        f"{sw_select}"
        "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
        "event_timestamp >= {window_start:DateTime64(3)} AS is_w, "
        "custom_fields['fastly_error'] != '' AS _is_fe, "
        "(custom_fields['ja4'] != '' AND custom_fields['p_type'] != 'hosting') AS _is_rfd, "
        "if(custom_fields['fastly_error'] != '', custom_fields['fastly_error'], '') AS _fe_k, "
        "if(custom_fields['ja4'] != '' AND custom_fields['p_type'] != 'hosting', custom_fields['ja4'], '') AS _rfd_k "
        f"FROM {target} PREWHERE {pk_scope} "
        "AND event_timestamp >= {baseline_start:DateTime64(3)} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{filter_pred} "
        "AND (custom_fields['fastly_error'] != '' "
        "OR (custom_fields['ja4'] != '' AND custom_fields['p_type'] != 'hosting'))"
        f"{fence_where}"
        ") "
        "GROUP BY GROUPING SETS ((_fe_k), (_rfd_k)) "
        "HAVING (_g_fe = 0 AND _fe_k != '' AND _fe_w >= 5 "
        "AND (_fe_b = 0 OR _fe_w > _fe_b / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2)) "
        "OR (_g_fe = 1 AND _rfd_k != '' AND _rfd_w_ips >= 30 AND _rfd_w_asns >= 5)"
        ")"
        ") "
        f"WHERE _rn <= if(_q = 'fastly_error_spike', {fe_limit}, 10) "
        "ORDER BY _q, _rn"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def fused_sbv_and_shield_edge_only_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    filter_clause: str = "",
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    include_oip: bool = False,
) -> str:
    """Single-pass fusion of ``stale_browser_version`` (no IPs), edge-only ``shield_path_degradation``, and optional ``origin_ip_failure``."""
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    if baseline_sample_plan is not None:
        b_stride = 1
        b_scale = format_sample_weight_scale(baseline_sample_plan[1])
    else:
        b_stride = baseline_sample_stride(baseline_hours)
        b_scale = f" * {b_stride}" if b_stride > 1 else ""
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    time_sample = build_pk_time_sample_clause(
        b_stride=b_stride,
        w_stride=w_stride,
        window_only=False,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=window_end,
        baseline_sample_plan=baseline_sample_plan,
    )
    weighted = weight_counts and not constant_sample_weight
    sw_select = f"{_sample_weight_sql(target)} AS _sw, " if weighted else ""
    ua_w_expr = "sumIf(_sw, is_w)" if weighted else "countIf(is_w)"
    ua_b_expr = "sumIf(_sw, is_b)" if weighted else "countIf(is_b)"
    sp_w_cnt_expr = "sumIf(_sw, _is_sp AND is_w)" if weighted else "countIf(_is_sp AND is_w)"
    if is_v2:
        is_sp_expr = "(isNotNull(`_cf_ottfb`) AND `_cf_edge` = 1 AND custom_fields['rid'] != '')"
        ottfb_ms_expr = "ifNull(toFloat64(`_cf_ottfb`), 0.0) / 1000.0"
        oip_col = "`_cf_oip`"
        oip_ok_expr = "(`_cf_oip` != '' AND isNotNull(`_cf_ost`))"
        oip_5xx_expr = "(`_cf_ost` >= 500)"
    else:
        is_sp_expr = (
            "(custom_fields['ottfb'] != '' AND toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL "
            "AND custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE') AND custom_fields['rid'] != '')"
        )
        ottfb_ms_expr = "ifNull(toFloat64OrNull(custom_fields['ottfb']), 0.0) / 1000.0"
        oip_col = "custom_fields['oip']"
        oip_ok_expr = "(custom_fields['oip'] != '' AND toInt32OrNull(custom_fields['ost']) IS NOT NULL)"
        oip_5xx_expr = "(toInt32OrNull(custom_fields['ost']) >= 500)"
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    ua_expr = (
        "if(position(_raw_ua, 'Chrome/') > 0 "
        "AND NOT multiSearchAnyCaseInsensitive(_raw_ua, ['bot', 'crawler', 'spider']), _raw_ua, '') AS _ua, "
    )
    if not include_oip:
        sql = (
            "SELECT _q, _r FROM ("
            "SELECT "
            "if(_g_ua = 0, 'stale_browser_version', 'shield_path_degradation') AS _q, "
            "if(_g_ua = 0, "
            "formatRow('JSONEachRow', concat('Chrome ', _cv) AS label, _w_reqs AS w_reqs, "
            "toUInt64(0) AS w_ips, _surge AS surge_ratio), "
            "formatRow('JSONEachRow', _pop AS edge_pop, 'Direct to Origin' AS shield_pop, "
            "_sp_w_p50 AS w_p50, _sp_b_p50 AS b_p50, _sp_w_cnt AS w_cnt)"
            ") AS _r, "
            "row_number() OVER (PARTITION BY _g_ua "
            "ORDER BY if(_g_ua = 0, _surge, _sp_w_p50 / nullIf(_sp_b_p50, 0)) DESC) AS _rn "
            "FROM ("
            "WITH by_ua AS ("
            "SELECT "
            "grouping(_ua) AS _g_ua, _ua, _pop, "
            f"{ua_w_expr} AS _ua_w_reqs, {ua_b_expr} AS _ua_b_reqs, "
            "quantileIf(0.50)(_ottfb_ms, _is_sp AND is_w) AS _sp_w_p50_raw, "
            "quantileIf(0.50)(_ottfb_ms, _is_sp AND is_b) AS _sp_b_p50_raw, "
            f"{sp_w_cnt_expr} AS _sp_w_cnt_raw "
            "FROM ("
            "SELECT "
            f"{_column_expr('ua', target)} AS _raw_ua, "
            f"{ua_expr}"
            "toLowCardinality(custom_fields['pop']) AS _pop, "
            f"{sw_select}"
            "event_timestamp >= {window_start:DateTime64(3)} AS is_w, "
            "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
            f"{is_sp_expr} AS _is_sp, "
            f"{ottfb_ms_expr} AS _ottfb_ms "
            f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
            f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} AND (position({_column_expr('ua', target)}, 'Chrome/') > 0 OR {is_sp_expr}){filter_pred}"
            f"{fence_where}"
            ") "
            "GROUP BY GROUPING SETS ((_ua), (_pop))"
            ") "
            "SELECT "
            "_g_ua, "
            r"if(_g_ua = 0 AND _ua != '', extract(_ua, 'Chrome/([0-9]+)\.'), '') AS _cv, "
            "_pop, "
            f"(sum(_ua_w_reqs){w_scale}) AS _w_reqs, "
            f"(sum(_ua_b_reqs){b_scale}) AS _b_reqs, "
            f"(sum(_ua_w_reqs){w_scale}) * 1.0 / "
            f"greatest((sum(_ua_b_reqs){b_scale}) / greatest({{baseline_hours:Float64}}, 1.0) * {{window_hours:Float64}}, 1.0) "
            "AS _surge, "
            "any(_sp_w_p50_raw) AS _sp_w_p50, "
            "any(_sp_b_p50_raw) AS _sp_b_p50, "
            f"(any(_sp_w_cnt_raw){w_scale}) AS _sp_w_cnt "
            "FROM by_ua "
            "WHERE (_g_ua = 1) OR _ua != '' "
            "GROUP BY _g_ua, _cv, _pop "
            "HAVING (_g_ua = 0 AND _cv != '' AND toInt32OrZero(_cv) < 131 AND _w_reqs >= 500 "
            "AND _w_reqs > _b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2.5) "
            "OR (_g_ua = 1 AND _sp_w_cnt >= 5 AND _sp_w_p50 > _sp_b_p50 * 1.5)"
            ")"
            ") "
            "WHERE _rn <= if(_q = 'stale_browser_version', 10, 20) "
            "ORDER BY _q, _rn"
        )
        return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)

    oip_reqs_expr = "sumIf(_sw, _is_oip)" if weighted else "countIf(_is_oip)"
    oip_5xx_agg_expr = "sumIf(_sw, _is_oip AND _oip_5xx = 1)" if weighted else "countIf(_is_oip AND _oip_5xx = 1)"
    sql = (
        "SELECT _q, _r FROM ("
        "SELECT "
        "multiIf(_g_ua = 0, 'stale_browser_version', _g_pop = 0, 'shield_path_degradation', 'origin_ip_failure') AS _q, "
        "multiIf("
        "_g_ua = 0, formatRow('JSONEachRow', concat('Chrome ', _cv) AS label, _w_reqs AS w_reqs, "
        "toUInt64(0) AS w_ips, _surge AS surge_ratio), "
        "_g_pop = 0, formatRow('JSONEachRow', _pop AS edge_pop, 'Direct to Origin' AS shield_pop, "
        "_sp_w_p50 AS w_p50, _sp_b_p50 AS b_p50, _sp_w_cnt AS w_cnt), "
        "formatRow('JSONEachRow', _oip AS oip, _oip_reqs AS requests, "
        "_oip_err_pct AS error_pct, _oip_median_rate AS median_rate)"
        ") AS _r, "
        "_oip_err_pct, _oip_median_rate, "
        "row_number() OVER (PARTITION BY _g_ua, _g_pop "
        "ORDER BY multiIf(_g_ua = 0, _surge, _g_pop = 0, _sp_w_p50 / nullIf(_sp_b_p50, 0), _oip_err_pct) DESC) AS _rn "
        "FROM ("
        "SELECT *, "
        "quantileExactInclusive(0.5)(_oip_err_pct) OVER (PARTITION BY _g_ua, _g_pop) AS _oip_median_rate "
        "FROM ("
        "WITH by_ua AS ("
        "SELECT "
        "grouping(_ua) AS _g_ua, grouping(_pop) AS _g_pop, _ua, _pop, _oip, "
        f"{ua_w_expr} AS _ua_w_reqs, {ua_b_expr} AS _ua_b_reqs, "
        "quantileIf(0.50)(_ottfb_ms, _is_sp AND is_w) AS _sp_w_p50_raw, "
        "quantileIf(0.50)(_ottfb_ms, _is_sp AND is_b) AS _sp_b_p50_raw, "
        f"{sp_w_cnt_expr} AS _sp_w_cnt_raw, "
        f"{oip_reqs_expr} AS _oip_raw_reqs, "
        f"{oip_5xx_agg_expr} AS _oip_raw_5xx "
        "FROM ("
        "SELECT "
        f"{_column_expr('ua', target)} AS _raw_ua, "
        f"{ua_expr}"
        "toLowCardinality(custom_fields['pop']) AS _pop, "
        f"if(is_w, if({oip_ok_expr}, {oip_col}, ''), '') AS _oip, "
        f"if(is_w, toUInt8({oip_ok_expr}), toUInt8(0)) AS _is_oip, "
        f"if(is_w, if({oip_ok_expr} AND {oip_5xx_expr}, toUInt8(1), toUInt8(0)), toUInt8(0)) AS _oip_5xx, "
        f"{sw_select}"
        "event_timestamp >= {window_start:DateTime64(3)} AS is_w, "
        "event_timestamp < {window_start:DateTime64(3)} AS is_b, "
        f"{is_sp_expr} AS _is_sp, "
        f"{ottfb_ms_expr} AS _ottfb_ms "
        f"FROM {target} PREWHERE {pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{time_sample} "
        f"AND (position({_column_expr('ua', target)}, 'Chrome/') > 0 OR {is_sp_expr} "
        f"OR (event_timestamp >= {{window_start:DateTime64(3)}} AND {oip_ok_expr})){filter_pred}"
        f"{fence_where}"
        ") "
        "GROUP BY GROUPING SETS ((_ua), (_pop), (_oip))"
        ") "
        "SELECT "
        "_g_ua, _g_pop, "
        r"if(_g_ua = 0 AND _ua != '', extract(_ua, 'Chrome/([0-9]+)\.'), '') AS _cv, "
        "_pop, _oip, "
        f"(sum(_ua_w_reqs){w_scale}) AS _w_reqs, "
        f"(sum(_ua_b_reqs){b_scale}) AS _b_reqs, "
        f"(sum(_ua_w_reqs){w_scale}) * 1.0 / "
        f"greatest((sum(_ua_b_reqs){b_scale}) / greatest({{baseline_hours:Float64}}, 1.0) * {{window_hours:Float64}}, 1.0) "
        "AS _surge, "
        "any(_sp_w_p50_raw) AS _sp_w_p50, "
        "any(_sp_b_p50_raw) AS _sp_b_p50, "
        f"(any(_sp_w_cnt_raw){w_scale}) AS _sp_w_cnt, "
        f"(any(_oip_raw_reqs){w_scale}) AS _oip_reqs, "
        "round(any(_oip_raw_5xx) * 100.0 / nullIf(any(_oip_raw_reqs), 0), 1) AS _oip_err_pct "
        "FROM by_ua "
        "WHERE (_g_ua = 0 AND _ua != '') OR (_g_ua = 1 AND _g_pop = 0) OR (_g_ua = 1 AND _g_pop = 1 AND _oip != '') "
        "GROUP BY _g_ua, _g_pop, _cv, _pop, _oip "
        "HAVING (_g_ua = 0 AND _cv != '' AND toInt32OrZero(_cv) < 131 AND _w_reqs >= 500 "
        "AND _w_reqs > _b_reqs / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 2.5) "
        "OR (_g_ua = 1 AND _g_pop = 0 AND _sp_w_cnt >= 5 AND _sp_w_p50 > _sp_b_p50 * 1.5) "
        "OR (_g_ua = 1 AND _g_pop = 1 AND _oip_reqs >= 10)"
        ")"
        ")"
        ") "
        "WHERE (_q = 'stale_browser_version' AND _rn <= 10) "
        "OR (_q = 'shield_path_degradation' AND _rn <= 20) "
        "OR (_q = 'origin_ip_failure' AND _oip_err_pct > _oip_median_rate * 3 AND _oip_err_pct > 5) "
        "ORDER BY _q, _rn"
    )
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def fused_sbv_and_shield_edge_only_window_sql(
    *,
    use_cf: bool = False,
    params: Mapping[str, Any] | None = None,
    filter_clause: str = "",
    baseline_hours: float = 0.0,
    window_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    row_sample_stride: int = 1,
    row_sample_exact: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
    include_oip: bool = False,
) -> str:
    """Phase 1 (window-only) for SBV/shield-edge/OIP: finishes OIP and finds qualifying CVs and POPs."""
    del baseline_hours, baseline_start, baseline_sample_plan
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    base_w_stride = 1 if row_sample_exact else window_sample_stride(window_hours)
    w_stride = max(base_w_stride, max(1, row_sample_stride))
    w_scale = f" * {w_stride}" if w_stride > 1 else ""
    w_only_sample = (
        build_pk_time_sample_clause(
            w_stride=w_stride,
            window_only=True,
            window_start=window_start,
            window_end=window_end,
        )
        if w_stride > 1
        else ""
    )
    weighted = weight_counts and not constant_sample_weight
    sw_expr = _sample_weight_sql(target)
    cnt_expr = f"sum({sw_expr})" if weighted else "count()"
    oip_5xx_agg = f"sumIf({sw_expr}, _oip_5xx = 1)" if weighted else "countIf(_oip_5xx = 1)"
    ua_col = _column_expr("ua", target)
    if is_v2:
        sp_pre_expr = "`_cf_edge` = 1 AND isNotNull(`_cf_ottfb`)"
        sp_rid_expr = "custom_fields['rid'] != ''"
        ottfb_ms_expr = "ifNull(toFloat64(`_cf_ottfb`), 0.0) / 1000.0"
        oip_col = "`_cf_oip`"
        oip_ok_expr = "(`_cf_oip` != '' AND isNotNull(`_cf_ost`))"
        oip_5xx_expr = "(`_cf_ost` >= 500)"
    else:
        sp_pre_expr = (
            "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE') "
            "AND custom_fields['ottfb'] != '' AND toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL"
        )
        sp_rid_expr = "custom_fields['rid'] != ''"
        ottfb_ms_expr = "ifNull(toFloat64OrNull(custom_fields['ottfb']), 0.0) / 1000.0"
        oip_col = "custom_fields['oip']"
        oip_ok_expr = "(custom_fields['oip'] != '' AND toInt32OrNull(custom_fields['ost']) IS NOT NULL)"
        oip_5xx_expr = "(toInt32OrNull(custom_fields['ost']) >= 500)"
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    time_pre = (
        f"{pk_scope} AND event_timestamp >= {{window_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_end:DateTime64(3)}}{w_only_sample}{filter_pred}"
    )
    fence_where = f" WHERE {batch_fence}" if batch_fence else ""
    sp_where = f" WHERE {batch_fence} AND {sp_rid_expr}" if batch_fence else f" WHERE {sp_rid_expr}"
    sbv_arm = (
        "SELECT '_sbv_w' AS _q, formatRow('JSONEachRow', _cv AS cv, _w_reqs AS w_reqs) AS _r, toUInt64(0) AS _rn "
        "FROM ("
        rf"SELECT extract({ua_col}, 'Chrome/([0-9]+)\.') AS _cv, ({cnt_expr}{w_scale}) AS _w_reqs "
        f"FROM {target} PREWHERE {time_pre} "
        f"AND position({ua_col}, 'Chrome/') > 0 "
        f"AND NOT multiSearchAnyCaseInsensitive({ua_col}, ['bot', 'crawler', 'spider'])"
        f"{fence_where} "
        "GROUP BY _cv "
        "HAVING _cv != '' AND toInt32OrZero(_cv) < 131 AND _w_reqs >= 500"
        ")"
    )
    sp_arm = (
        "SELECT '_sp_w' AS _q, "
        "formatRow('JSONEachRow', _pop AS pop, _sp_w_p50 AS w_p50, _sp_w_cnt AS w_cnt) AS _r, "
        "toUInt64(0) AS _rn "
        "FROM ("
        "SELECT toLowCardinality(custom_fields['pop']) AS _pop, "
        f"quantile(0.50)({ottfb_ms_expr}) AS _sp_w_p50, "
        f"({cnt_expr}{w_scale}) AS _sp_w_cnt "
        f"FROM {target} PREWHERE {time_pre} AND {sp_pre_expr}"
        f"{sp_where} "
        "GROUP BY _pop "
        "HAVING _sp_w_cnt >= 5"
        ")"
    )
    arms = [sbv_arm, sp_arm]
    if include_oip:
        oip_arm = (
            "SELECT 'origin_ip_failure' AS _q, "
            "formatRow('JSONEachRow', _oip AS oip, _oip_reqs AS requests, "
            "_oip_err_pct AS error_pct, _oip_median_rate AS median_rate) AS _r, "
            "_rn "
            "FROM ("
            "SELECT _oip, _oip_reqs, _oip_err_pct, _oip_median_rate, "
            "row_number() OVER (ORDER BY _oip_err_pct DESC) AS _rn "
            "FROM ("
            "SELECT _oip, _oip_reqs, _oip_err_pct, "
            "quantileExactInclusive(0.5)(_oip_err_pct) OVER () AS _oip_median_rate "
            "FROM ("
            f"SELECT _oip, "
            f"({cnt_expr}{w_scale}) AS _oip_reqs, "
            f"round(({oip_5xx_agg}) * 100.0 / nullIf({cnt_expr}, 0), 1) AS _oip_err_pct "
            f"FROM (SELECT {oip_col} AS _oip, toUInt8({oip_5xx_expr}) AS _oip_5xx"
            f"{f', {sw_expr} AS _sw' if weighted else ''} "
            f"FROM {target} PREWHERE {time_pre} AND {oip_ok_expr}{fence_where}) "
            f"GROUP BY _oip HAVING _oip_reqs >= 10"
            ")"
            ")"
            "WHERE _oip_err_pct > _oip_median_rate * 3 AND _oip_err_pct > 5"
            ")"
        )
        if weighted:
            oip_arm = oip_arm.replace(f"sumIf({sw_expr}, _oip_5xx = 1)", "sumIf(_sw, _oip_5xx = 1)").replace(
                f"sum({sw_expr})", "sum(_sw)"
            )
        arms.append(oip_arm)
    sql = f"SELECT _q, _r FROM ({' UNION ALL '.join(arms)}) ORDER BY _q, _rn"
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def fused_sbv_and_shield_edge_only_baseline_sql(
    qual_cvs: Sequence[str],
    qual_pops: Sequence[str],
    *,
    use_cf: bool = False,
    params: dict[str, Any] | None = None,
    filter_clause: str = "",
    baseline_hours: float = 0.0,
    baseline_start: datetime | None = None,
    window_start: datetime | None = None,
    weight_counts: bool = False,
    constant_sample_weight: bool = False,
    table: str | None = None,
    baseline_sample_plan: BaselineSamplePlan | None = None,
) -> str | None:
    """Phase 2 (baseline-only) for surviving SBV Chrome versions and shield-edge POPs; drops OIP/OST."""
    if not qual_cvs and not qual_pops:
        return None
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    pk_scope, batch_fence = split_visible_fact_clauses("request", table=target)
    if baseline_sample_plan is not None:
        b_scale = format_sample_weight_scale(baseline_sample_plan[1])
    else:
        b_stride = baseline_sample_stride(baseline_hours)
        b_scale = f" * {b_stride}" if b_stride > 1 else ""
    b_only_sample = _baseline_only_sample_clause(
        baseline_hours=baseline_hours,
        baseline_start=baseline_start,
        window_start=window_start,
        baseline_sample_plan=baseline_sample_plan,
    )
    weighted = weight_counts and not constant_sample_weight
    cnt_expr = f"sum({_sample_weight_sql(target)})" if weighted else "count()"
    filter_pred = f" AND ({filter_clause})" if filter_clause else ""
    time_pre = (
        f"{pk_scope} AND event_timestamp >= {{baseline_start:DateTime64(3)}} "
        f"AND event_timestamp < {{window_start:DateTime64(3)}}{b_only_sample}{filter_pred}"
    )
    arms: list[str] = []
    if qual_cvs:
        ua_col = _column_expr("ua", target)
        cv_needles = ", ".join(clickhouse_string_literal(f"Chrome/{cv}.") for cv in qual_cvs)
        cv_in_sql = _str_in_sql(qual_cvs, "sbv_b_cv", params)
        sbv_where_parts = ([batch_fence] if batch_fence else []) + [
            rf"extract({ua_col}, 'Chrome/([0-9]+)\.') IN {cv_in_sql}"
        ]
        arms.append(
            "SELECT '_sbv_b' AS _q, formatRow('JSONEachRow', _cv AS cv, _b_reqs AS b_reqs) AS _r "
            "FROM ("
            rf"SELECT extract({ua_col}, 'Chrome/([0-9]+)\.') AS _cv, ({cnt_expr}{b_scale}) AS _b_reqs "
            f"FROM {target} PREWHERE {time_pre} "
            f"AND multiSearchAny({ua_col}, [{cv_needles}]) "
            f"AND NOT multiSearchAnyCaseInsensitive({ua_col}, ['bot', 'crawler', 'spider']) "
            f"WHERE {' AND '.join(sbv_where_parts)} "
            "GROUP BY _cv"
            ")"
        )
    if qual_pops:
        pop_in_sql = _str_in_sql(qual_pops, "sp_b_pop", params)
        if is_v2:
            sp_pre_expr = "`_cf_edge` = 1 AND isNotNull(`_cf_ottfb`)"
            ottfb_ms_expr = "ifNull(toFloat64(`_cf_ottfb`), 0.0) / 1000.0"
        else:
            sp_pre_expr = (
                "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE') "
                "AND custom_fields['ottfb'] != '' AND toFloat64OrNull(custom_fields['ottfb']) IS NOT NULL"
            )
            ottfb_ms_expr = "ifNull(toFloat64OrNull(custom_fields['ottfb']), 0.0) / 1000.0"
        sp_where_parts = ([batch_fence] if batch_fence else []) + ["custom_fields['rid'] != ''"]
        arms.append(
            "SELECT '_sp_b' AS _q, formatRow('JSONEachRow', _pop AS pop, _sp_b_p50 AS b_p50) AS _r "
            "FROM ("
            "SELECT toLowCardinality(custom_fields['pop']) AS _pop, "
            f"quantile(0.50)({ottfb_ms_expr}) AS _sp_b_p50 "
            f"FROM {target} PREWHERE {time_pre} "
            f"AND toLowCardinality(custom_fields['pop']) IN {pop_in_sql} "
            f"AND {sp_pre_expr} "
            f"WHERE {' AND '.join(sp_where_parts)} "
            "GROUP BY _pop"
            ")"
        )
    sql = f"/* insight:fused_sbv_and_shield_baseline */ {' UNION ALL '.join(arms)}"
    return rewrite_materialized_cf(sql, params, use_cf=use_cf, table=target)


def _detection_for(insight_id: str, enabled_fields: AbstractSet[str]) -> Detection | None:
    fingerprint = _fingerprint_column(enabled_fields)
    if insight_id == "botnet_grouping":
        return botnet_grouping(fingerprint) if fingerprint else None
    if insight_id == "repeated_patterns_fp":
        return repeated_patterns_fp(fingerprint) if fingerprint else None
    if insight_id == "impossible_distance":
        from backend.utils.pop_utils import get_pop_lat_lon_map

        pops = {
            code: (float(lat), float(lon))
            for code, (lat, lon) in get_pop_lat_lon_map().items()
            if lat is not None and lon is not None and POP_CODE.fullmatch(code)
        }
        if not pops or not fingerprint:
            return None
        return impossible_distance(pops, fingerprint, edge_only="edge" in enabled_fields)
    return DETECTIONS.get(insight_id)
