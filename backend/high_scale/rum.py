"""High-scale RUM beacon health, analytics, and live event queries."""

from __future__ import annotations

import contextvars
import json
import os
import re as _re
from collections.abc import Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from pydantic import TypeAdapter, ValidationError

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.high_scale._common import (
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    decode_pct,
    format_iso_utc_or_empty,
    is_live_clickhouse_client,
    is_real_clickhouse_client,
    normalize_cache_bound,
    parse_time_window,
    pk_range_or_expr,
    range_value,
    request_timestamp_sql,
    visible_fact_clauses,
)
from backend.repositories.utils.filters import filter_spec_attr, iter_filter_specs, normalize_filter_key
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    digest_cache_key,
)
from backend.utils.bounded_cache import CacheRegistry

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_HS_RUM_CACHE_TTL = float(os.getenv("HIGH_SCALE_RUM_CACHE_TTL_SECONDS", "30"))
_rum_memo = ResponseMemo(ttl=max(_HS_RUM_CACHE_TTL, 1.0), maxsize=128, prewarmer=False, invalidate_on_ingest=False)
_rum_probe_memo = ResponseMemo(
    ttl=max(_HS_RUM_CACHE_TTL, 1.0), maxsize=128, prewarmer=False, invalidate_on_ingest=False
)
CacheRegistry.register("high_scale.rum._rum_memo", _rum_memo.cache)
CacheRegistry.register("high_scale.rum._rum_probe_memo", _rum_probe_memo.cache)

_iso = format_iso_utc_or_empty
# TTL of rum_vitals_facts and rum_error_facts (sql/rum_schema.sql).
RUM_FACT_RETENTION_DAYS = 30
_FILTER_ALIASES: dict[str, str] = {
    "path": "pathname",
    "page_url": "pathname",
    "url": "pathname",
    "browser_name": "browser",
    "os_name": "os",
    "device_type": "device",
    "rating": "metric_rating",
    "session_id": "client_id",
    "cid": "client_id",
    "message": "error_message",
    "error_type": "error_message",
    "filename": "error_file",
    "source": "error_file",
}
_SHARED_FILTER_COLUMNS = frozenset(
    {
        "browser",
        "os",
        "device",
        "country",
        "pathname",
        "city",
        "region",
        "pop",
        "tls",
        "req_id",
        "edge_sid",
        "trace_id",
        "resource_url",
        "asn",
        "client_id",
    }
)
_VITALS_ONLY_FILTER_COLUMNS = frozenset({"metric_name", "metric_rating", "metric_value"})
_ERRORS_ONLY_FILTER_COLUMNS = frozenset({"error_message", "error_file"})
_FILTER_COLUMNS = _SHARED_FILTER_COLUMNS | _VITALS_ONLY_FILTER_COLUMNS | _ERRORS_ONLY_FILTER_COLUMNS
_LOW_CARD_FILTER_COLUMNS = frozenset(
    {"browser", "os", "device", "country", "region", "pop", "tls", "asn", "metric_name", "metric_rating"}
)
_CASE_INSENSITIVE_FILTER_COLUMNS = frozenset(
    {"browser", "os", "device", "country", "pop", "tls", "metric_name", "metric_rating"}
)


_is_live_clickhouse_client = is_live_clickhouse_client


def _rum_sample_stride(span_s: float) -> int:
    if span_s >= 1_728_000:
        return 16
    if span_s >= 1_209_600:
        return 8
    if span_s >= 604_800:
        return 4
    return 1


# Up to about 2 s of ClickHouse work to count every row.
_RUM_EXACT_MAX_ROWS = 1_000_000
# Rows a sampled read may spend on whole days (see ``_rum_sample``).
_RUM_WHOLE_DAY_ROWS = 250_000
_DAY_S = 86_400
_SLOWEST_RID_PROBE_CAP = 500
_REQ_EDGE_PRE_MARGIN = timedelta(minutes=5)
_REQ_EDGE_POST_MARGIN = timedelta(minutes=2)
_REQ_EDGE_MAX_MARGIN = timedelta(minutes=10)


def _parse_opt_utc_dt(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    dt = value if isinstance(value, datetime) else range_value(value)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _extract_ttlb_bounds(rows: Any) -> tuple[datetime, datetime] | None:
    mins: list[datetime] = []
    maxs: list[datetime] = []
    for row in rows or ():
        if (mn := _parse_opt_utc_dt(row.get("min_ttlb_ts"))) is not None:
            mins.append(mn)
        if (mx := _parse_opt_utc_dt(row.get("max_ttlb_ts"))) is not None:
            maxs.append(mx)
    if not mins or not maxs:
        return None
    return min(mins), max(maxs)


def _clamp_req_edge_bounds(
    bounds: tuple[datetime, datetime], start: datetime, end: datetime
) -> tuple[datetime, datetime]:
    edge_start = max(start - _REQ_EDGE_MAX_MARGIN, bounds[0] - _REQ_EDGE_PRE_MARGIN)
    edge_end = min(end + _REQ_EDGE_MAX_MARGIN, bounds[1] + _REQ_EDGE_POST_MARGIN)
    return edge_start, edge_end


def _rum_sample_windows(stride: int, *, start: datetime, end: datetime) -> list[tuple[int, int]]:
    """One contiguous ``1/stride`` window of every UTC day in ``[start, end)``."""
    if stride <= 1 or end <= start:
        return []
    s_utc = start.astimezone(UTC)
    e_utc = end.astimezone(UTC)
    windows: list[tuple[int, int]] = []
    day_cur = s_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    day_index = 0
    while day_cur < e_utc:
        seg_start = max(s_utc, day_cur)
        seg_end = min(e_utc, day_cur + timedelta(days=1))
        seg_s = (seg_end - seg_start).total_seconds()
        if seg_s > 0:
            win_s = min(int(seg_s), max(60, round(seg_s / stride)))
            slack = max(0, int(seg_s) - win_s)
            # Rotate across UTC days so large-window sampling covers the diurnal cycle.
            offset_s = ((day_index * win_s) % (slack + 1)) if slack > 0 else 0
            w_start = int(seg_start.timestamp()) + offset_s
            w_end = w_start + win_s
            if w_end > w_start:
                windows.append((w_start, w_end))
        day_cur += timedelta(days=1)
        day_index += 1
    return windows


def _req_pk_clause_for_windows(windows: list[tuple[int, int]], *, req_margin_s: int = 600) -> str:
    if not windows:
        return "1"
    req_merged: list[tuple[int, int]] = []
    for w_start, w_end in windows:
        rs, re = w_start - req_margin_s, w_end + req_margin_s
        if req_merged and rs <= req_merged[-1][1]:
            req_merged[-1] = (req_merged[-1][0], max(req_merged[-1][1], re))
        else:
            req_merged.append((rs, re))
    return pk_range_or_expr(req_merged)


def _rum_pk_sample_clauses(
    stride: int,
    *,
    start: datetime,
    end: datetime,
    req_margin_s: int = 600,
) -> tuple[str, str]:
    rum_windows = _rum_sample_windows(stride, start=start, end=end)
    if not rum_windows:
        return "1", "1"
    return pk_range_or_expr(rum_windows), _req_pk_clause_for_windows(rum_windows, req_margin_s=req_margin_s)


class _RumSample(NamedTuple):
    """How one kind of row is read over a sampled range."""

    windows: list[tuple[int, int]]
    # UTC day start -> how many real rows a row read from that day stands for.
    day_weights: dict[int, float]

    @property
    def pk_clause(self) -> str:
        return pk_range_or_expr(self.windows) if self.windows else "1"

    def weight_expr(self, *, sub_sampled: bool = True, scalar: bool = False) -> str:
        if not self.day_weights:
            return _ROW_WEIGHT if sub_sampled else "1.0"
        if scalar and (uniform := _uniform_day_weight(self)) is not None:
            if not sub_sampled:
                return f"{uniform:.6f}"
            return _ROW_WEIGHT if uniform == 1.0 else f"(({_ROW_WEIGHT}) * {uniform:.6f})"
        days = ", ".join(str(day) for day in self.day_weights)
        weights = ", ".join(f"{weight:.6f}" for weight in self.day_weights.values())
        day = "toUnixTimestamp(toStartOfDay(event_timestamp, 'UTC'))"
        xform = f"transform({day}, [{days}], [{weights}], 1.0)"
        return f"(({_ROW_WEIGHT}) * {xform})" if sub_sampled else xform

    @property
    def weight(self) -> str:
        return self.weight_expr(sub_sampled=True, scalar=False)


_RUM_UNSAMPLED = _RumSample([], {})


def _rum_sample(
    windows: list[tuple[int, int]], days: dict[int, tuple[int, int]], *, whole_day_rows: int = 0
) -> _RumSample:
    """Weights a sample so that every UTC day adds up to its real row count.

    ``days`` maps a day to its ``(total, sampled)`` rows. Traffic comes in bursts, so a day's window
    can hold any share of it, or none: up to ``whole_day_rows`` rows are read as whole days instead,
    first the days whose window is empty, then the smallest. Rows of a day still missed are spread
    over the others, which keeps the total right.
    """
    whole: set[int] = set()
    for day, (total, sampled) in sorted(days.items(), key=lambda item: (item[1][1] > 0, item[1][0])):
        if 0 < total <= whole_day_rows:
            whole_day_rows -= total
            whole.add(day)
    read: list[tuple[int, int]] = []
    weights: dict[int, float] = {}
    for w_start, w_end in windows:
        day = w_start - w_start % _DAY_S
        total, sampled = days.get(day, (0, 0))
        if day in whole:
            read.append((day, day + _DAY_S))
            weights[day] = 1.0
        elif sampled:
            read.append((w_start, w_end))
            weights[day] = total / sampled
    covered = sum(days[day][0] for day in weights)
    if not covered:
        return _RumSample(windows, {})
    missed = sum(total for total, _ in days.values()) / covered
    return _RumSample(read, {day: weight * missed for day, weight in weights.items()})


_decode_pct = decode_pct


_BEACON_IDENTITY = (
    "coalesce(nullIf(req_id, ''), nullIf(toString(request_event_id), ''), "
    "ifNull(concat(nullIf(client_id, ''), '_', "
    "toString(toInt64(round(toUnixTimestamp64Milli(event_timestamp) / 1000.0)))), toString(event_id)))"
)
# Hash lazily in branch order without string concatenation; keep float-rounded seconds to match _BEACON_IDENTITY.
_BEACON_HASH = (
    "multiIf("
    "req_id != '', cityHash64(toUInt8(1), req_id), "
    "isNotNull(request_event_id), cityHash64(toUInt8(2), assumeNotNull(request_event_id)), "
    "client_id != '', cityHash64(toUInt8(3), client_id, "
    "toInt64(round(toUnixTimestamp64Milli(event_timestamp) / 1000.0))), "
    "cityHash64(toUInt8(4), event_id))"
)
# A resource timing (`ttlb`) measures one request, not a page view: page-level readers skip it.
_PAGE_VITALS = "metric_name != 'ttlb'"
# The tracker reports only a sample of sessions when an admin lowers the sample rate. Each
# stored row keeps the rate it was collected at, so a row stands for 1 / rate real ones
# (inverse-probability weighting). Rows written before sampling existed have rate 1.
_ROW_WEIGHT = "if(sample_rate > 0 AND sample_rate < 1, 1 / sample_rate, 1)"


def _weighted_beacons(condition: str = "1", *, identity: str = "beacon_id", weight: str = "w") -> str:
    """Estimated real beacons: each distinct beacon counted once, at its largest matching weight."""
    return f"toUInt64(round(arraySum(mapValues(maxMapIf(map({identity}, {weight}), {condition})))))"


def _distinct_beacons(condition: str = "1", *, identity: str = "beacon_id") -> str:
    """Distinct beacons when every matching row has weight 1 (avoids Map allocation)."""
    if condition == "1":
        return f"toUInt64(uniqCombined64({identity}))"
    return f"toUInt64(uniqCombined64If({identity}, {condition}))"


def _scaled_beacons(condition: str, scale: float, *, identity: str = "beacon_id") -> str:
    """Distinct beacons multiplied by a constant sample weight."""
    if scale == 1.0:
        return _distinct_beacons(condition, identity=identity)
    uniq = f"uniqCombined64({identity})" if condition == "1" else f"uniqCombined64If({identity}, {condition})"
    return f"toUInt64(round({uniq} * {scale:.6f}))"


def _uniform_day_weight(sample: _RumSample) -> float | None:
    """Return the single weight shared by all days in ``sample``, or ``None`` if weights vary."""
    if not sample.day_weights:
        return 1.0
    rounded = {round(weight, 6) for weight in sample.day_weights.values()}
    return next(iter(rounded)) if len(rounded) == 1 else None


_RUM_FILTERS_ADAPTER: TypeAdapter[dict[str, Any]] = TypeAdapter(dict[str, Any])


def parse_rum_filters(raw: str | None) -> dict[str, Any]:
    """Decode the ``filters`` query parameter (a JSON object of ``{column: {mode, values}}``)."""
    if not raw:
        return {}
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError("filters must be valid JSON") from exc
    try:
        return _RUM_FILTERS_ADAPTER.validate_python(payload)
    except ValidationError as exc:
        raise ValueError("filters must be a JSON object") from exc


def _filter_clauses_split(
    filters: Mapping[str, Any] | None,
    *,
    dataset: Literal["both", "vitals", "errors"] = "both",
) -> tuple[list[str], list[str], dict[str, Any]]:
    prewhere_clauses: list[str] = []
    where_clauses: list[str] = []
    params: dict[str, Any] = {}
    unsupported: list[str] = []
    flattened = [(k, s) for k, raw_spec in (filters or {}).items() for s in iter_filter_specs(raw_spec)]
    for i, (raw_key, spec) in enumerate(flattened):
        raw_values = filter_spec_attr(spec, "values") or []
        values = [v for v in raw_values if v is not None and not (isinstance(v, str) and v.strip() == "")]
        if not values:
            continue
        raw_norm = normalize_filter_key(raw_key)
        column = _FILTER_ALIASES.get(raw_norm, raw_norm)
        if column not in _FILTER_COLUMNS:
            unsupported.append(raw_key)
            continue
        mode = str(filter_spec_attr(spec, "mode") or "include")
        if (dataset == "errors" and column in _VITALS_ONLY_FILTER_COLUMNS) or (
            dataset == "vitals" and column in _ERRORS_ONLY_FILTER_COLUMNS
        ):
            if mode != "exclude":
                where_clauses.append("0")
            continue
        case_insensitive = column in _CASE_INSENSITIVE_FILTER_COLUMNS
        is_float = column == "metric_value"
        names: list[str] = []
        for j, value in enumerate(values):
            name = f"flt_{i}_{j}"
            if is_float:
                try:
                    fval = float(value)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"invalid numeric value for {raw_key}") from exc
                if not (fval == fval) or fval in (float("inf"), float("-inf")):
                    raise ValueError(f"invalid numeric value for {raw_key}")
                params[name] = fval
                names.append(f"{{{name}:Float64}}")
            else:
                params[name] = str(value).lower() if case_insensitive else str(value)
                names.append(f"{{{name}:String}}")
        operator = "NOT IN" if mode == "exclude" else "IN"
        col_expr = f"lower({column})" if case_insensitive else column
        clause = f"{col_expr} {operator} ({', '.join(names)})"
        if column in _LOW_CARD_FILTER_COLUMNS:
            prewhere_clauses.append(clause)
        else:
            where_clauses.append(clause)
    if unsupported:
        raise ValueError(f"high-scale RUM cannot filter on: {', '.join(sorted(unsupported))}")
    return prewhere_clauses, where_clauses, params


def _filter_clauses(
    filters: Mapping[str, Any] | None,
    *,
    dataset: Literal["both", "vitals", "errors"] = "both",
) -> tuple[list[str], dict[str, Any]]:
    prewhere_clauses, where_clauses, params = _filter_clauses_split(filters, dataset=dataset)
    return [*prewhere_clauses, *where_clauses], params


def _req_status_expr(is_v2: bool) -> str:
    return "toInt64(`_cf_status`)" if is_v2 else "toInt64OrNull(nullIf(_cf_status, ''))"


def _req_elapsed_expr(is_v2: bool) -> str:
    return "toFloat64(`_cf_elapsed`)" if is_v2 else "toFloat64OrNull(nullIf(_cf_elapsed, ''))"


def _req_ttfb_expr(is_v2: bool) -> str:
    return "`_cf_ttfb`" if is_v2 else "toFloat64OrNull(nullIf(_cf_ttfb, ''))"


def rum_analytics(
    service: HighScaleService, start_time: str | None, end_time: str | None, filters: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """Serve the standard RUM wire contract from visible, time-filtered facts."""
    start, end = parse_time_window(start_time, end_time, utc=True, now=datetime.now(UTC))
    if end < start:
        raise ValueError("RUM end time precedes start time")
    prewhere_filters, where_filters, vitals_params = _filter_clauses_split(filters, dataset="vitals")
    errors_prewhere, errors_where, errors_params = _filter_clauses_split(filters, dataset="errors")
    filter_params = {**vitals_params, **errors_params}
    filter_clauses = [*prewhere_filters, *where_filters]
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if _HS_RUM_CACHE_TTL > 0 and is_real_ch and start_time is not None and end_time is not None:
        digest = digest_cache_key(
            {
                "ep": "hs_rum_analytics",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(start_time),
                "e": normalize_cache_bound(end_time),
                "f": sorted((str(k), v) for k, v in (filters or {}).items()),
                "rt": request_facts_read_table(),
            },
            {"name": service.service_id, "service_id": service.service_id},
        )
        memo_key = f"{service.service_id}:{digest}"

    def _compute() -> dict[str, Any]:
        return _rum_analytics_compute(
            service,
            start,
            end,
            filter_clauses,
            filter_params,
            prewhere_filters=prewhere_filters,
            where_filters=where_filters,
            errors_prewhere_filters=errors_prewhere,
            errors_where_filters=errors_where,
        )

    if memo_key is not None:
        return _rum_memo.get_or_build(memo_key, "hs_rum_analytics", _compute)
    return _compute()


def _shape_rum_resource_latency_fields(row: Mapping[str, Any]) -> dict[str, Any]:
    def _opt_ms(key: str) -> float | None:
        val = row.get(key)
        if val is None:
            return None
        try:
            num = float(val)
        except (TypeError, ValueError):
            return None
        return round(num, 2) if num == num else None

    return {
        "requests": int(row.get("requests") or 0),
        "avg": _opt_ms("avg_ms") or 0.0,
        "p50": _opt_ms("p50_ms") or 0.0,
        "p95": _opt_ms("p95_ms") or 0.0,
        "p99": _opt_ms("p99_ms") or 0.0,
        "matched_requests": int(row.get("matched_requests") or 0),
        "edge_avg": _opt_ms("edge_avg_ms"),
        "edge_p50": _opt_ms("edge_p50_ms"),
        "edge_p95": _opt_ms("edge_p95_ms"),
        "edge_p99": _opt_ms("edge_p99_ms"),
    }


_REQ_EDGE_HOUR_PRUNE_SQL = (
    "AND toStartOfHour(event_timestamp) IN ("
    "SELECT arrayJoin([h1, h2]) FROM ("
    "SELECT toStartOfHour(event_timestamp - INTERVAL 5 MINUTE) AS h1, "
    "toStartOfHour(event_timestamp + INTERVAL 2 MINUTE) AS h2 "
    "FROM ttlb_rows WHERE req_id != '' "
    "GROUP BY h1, h2)) "
)


def _split_visible_fact_clauses(domain: str, *, table: str | None = None) -> tuple[str, str]:
    clauses = visible_fact_clauses(domain, table=table)
    pk_parts = [c for c in clauses if "batch_id" not in c and "high_scale_batch_publications" not in c]
    fence_parts = [c for c in clauses if c not in pk_parts]
    return " AND ".join(pk_parts), " AND ".join(fence_parts)


def _rum_analytics_compute(
    service: HighScaleService,
    start: datetime,
    end: datetime,
    filter_clauses: list[str],
    filter_params: dict[str, Any],
    *,
    prewhere_filters: list[str] | None = None,
    where_filters: list[str] | None = None,
    errors_prewhere_filters: list[str] | None = None,
    errors_where_filters: list[str] | None = None,
    allow_sampling: bool = True,
    _known_sub_sampled: tuple[bool, bool, bool] | None = None,
) -> dict[str, Any]:
    params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
    live_ch = _is_live_clickhouse_client(service.client)
    span_s = max(0.0, (end - start).total_seconds())
    rum_stride = _rum_sample_stride(span_s) if (live_ch and allow_sampling) else 1
    # Resource timings join request rows, so they keep the narrow windows both tables read.
    vitals_read = errors_read = ttlb_read = _RUM_UNSAMPLED
    req_pk_clause = "1"

    def prewhere_scope(domain: str, *extra: str) -> str:
        return " AND ".join(
            [
                *visible_fact_clauses(domain),
                "event_timestamp >= {start:DateTime64(3, 'UTC')}",
                "event_timestamp < {end:DateTime64(3, 'UTC')}",
                *extra,
            ]
        )

    ran_sample_probe = _known_sub_sampled is not None
    vitals_sub_sampled, errors_sub_sampled, ttlb_sub_sampled = _known_sub_sampled or (False, False, False)
    captured_rids: list[str] | None = None
    captured_edge_bounds: tuple[datetime, datetime] | None = None

    def _probe_wm_key() -> tuple[Any, ...] | None:
        wm_raw = getattr(service, "request_watermark", None)
        # Real ClickHouse supplies a lazy callable; skip resolving it here to avoid an extra query.
        wm = None if callable(wm_raw) else wm_raw
        if wm is None:
            return None
        return (
            wm.owner_epoch,
            normalize_cache_bound(wm.coverage_start),
            normalize_cache_bound(wm.coverage_end),
            wm.last_accepted_cursor,
            wm.last_archived_event_id,
            wm.last_visible_event_id,
            wm.exact,
        )

    if rum_stride > 1:
        ran_sample_probe = True
        windows = _rum_sample_windows(rum_stride, start=start, end=end)
        in_window = pk_range_or_expr(windows) if windows else "1"
        by_day = (
            f"toUnixTimestamp(toStartOfDay(event_timestamp, 'UTC')) AS day, count() AS total, "
            f"countIf({in_window}) AS in_sample, "
            "countIf(sample_rate > 0 AND sample_rate < 1) AS sub_sampled"
        )
        capture_rids = not filter_clauses
        vitals_rids_col = (
            f", groupUniqArrayIf({_SLOWEST_RID_PROBE_CAP + 1})(req_id, metric_name = 'ttlb' AND req_id != '' AND ({in_window})) AS sample_rids"
            f", minOrNullIf(event_timestamp, metric_name = 'ttlb' AND req_id != '' AND ({in_window})) AS min_ttlb_ts"
            f", maxOrNullIf(event_timestamp, metric_name = 'ttlb' AND req_id != '' AND ({in_window})) AS max_ttlb_ts"
            if capture_rids
            else ""
        )
        errors_rids_col = (
            ", CAST([] AS Array(String)) AS sample_rids"
            ", CAST(NULL AS Nullable(DateTime64(3, 'UTC'))) AS min_ttlb_ts"
            ", CAST(NULL AS Nullable(DateTime64(3, 'UTC'))) AS max_ttlb_ts"
            if capture_rids
            else ""
        )
        probe_sql = (
            f"/* rum_analytics_sample_probe */ SELECT if(metric_name = 'ttlb', 'ttlb', 'vitals') AS kind, {by_day}"
            f"{vitals_rids_col} "
            f"FROM rum_vitals_facts PREWHERE {prewhere_scope('rum_vitals')} GROUP BY kind, day "
            f"UNION ALL SELECT 'errors' AS kind, {by_day}{errors_rids_col} "
            f"FROM rum_error_facts PREWHERE {prewhere_scope('rum_errors')} GROUP BY kind, day"
        )
        probe_params = {"service_id": service.service_id, "start": start, "end": end}
        if _HS_RUM_CACHE_TTL > 0:
            probe_digest = digest_cache_key(
                {
                    "ep": "hs_rum_sample_probe",
                    "cid": client_cache_token(service.client),
                    "wm": _probe_wm_key(),
                    "s": normalize_cache_bound(start),
                    "e": normalize_cache_bound(end),
                    "st": rum_stride,
                    "r": capture_rids,
                },
                {"name": service.service_id, "service_id": service.service_id},
            )
            probe_key = f"{service.service_id}:{probe_digest}"
            probe_rows = _rum_probe_memo.get_or_build(
                probe_key,
                "hs_rum_sample_probe",
                lambda: {"rows": [dict(r) for r in (service.client.execute(probe_sql, probe_params) or ())]},
            ).get("rows", [])
        else:
            probe_rows = service.client.execute(probe_sql, probe_params) or ()
        rows_by_kind: dict[str, dict[int, tuple[int, int]]] = {"vitals": {}, "ttlb": {}, "errors": {}}
        sub_sampled_by_kind: dict[str, int] = {"vitals": 0, "ttlb": 0, "errors": 0}
        for row in probe_rows:
            kind = row["kind"]
            rows_by_kind[kind][int(row["day"])] = (int(row["total"]), int(row["in_sample"]))
            sub_sampled_by_kind[kind] += int(row.get("sub_sampled") or 0)
        totals = {kind: sum(total for total, _ in days.values()) for kind, days in rows_by_kind.items()}
        vitals_sub_sampled = sub_sampled_by_kind["vitals"] > 0
        errors_sub_sampled = sub_sampled_by_kind["errors"] > 0
        ttlb_sub_sampled = sub_sampled_by_kind["ttlb"] > 0
        if totals["vitals"] + totals["errors"] <= _RUM_EXACT_MAX_ROWS:
            rum_stride = 1
            req_pk_clause = "1"
        else:
            vitals_read = _rum_sample(windows, rows_by_kind["vitals"], whole_day_rows=_RUM_WHOLE_DAY_ROWS)
            ttlb_read = _rum_sample(windows, rows_by_kind["ttlb"])
            req_pk_clause = _req_pk_clause_for_windows(ttlb_read.windows)
            if totals["errors"] > _RUM_EXACT_MAX_ROWS:
                errors_read = _rum_sample(windows, rows_by_kind["errors"], whole_day_rows=_RUM_WHOLE_DAY_ROWS)
            if capture_rids:
                ttlb_probe_rows = [row for row in probe_rows if row.get("kind") == "ttlb"]
                captured_rids = list(
                    dict.fromkeys(str(rid) for row in ttlb_probe_rows for rid in (row.get("sample_rids") or ()) if rid)
                )[: _SLOWEST_RID_PROBE_CAP + 1]
                captured_edge_bounds = _extract_ttlb_bounds(ttlb_probe_rows)

    def quantile(level: float, value: str, *, weight: str = "w", combine: str = "", when: str = "") -> str:
        """A percentile over real rows: a sampled row counts for every row it stands for."""
        sampled = rum_stride > 1
        args = [value, *([f"toUInt64(round({weight}))"] if sampled else []), *([when] if when else [])]
        name = "quantileTDigestWeighted" if sampled else "quantileExactInclusive"
        return f"{name}{combine}({level})({', '.join(args)})"

    def average(value: str, *, when: str = "") -> str:
        if rum_stride > 1:
            when = when or "1"
            return f"sumIf({value} * w, {when}) / nullIf(sumIf(w, {when}), 0)"
        return f"avgOrNullIf({value}, {when})" if when else f"avg({value})"

    def vital_p75(metric: str) -> str:
        return quantile(0.75, "metric_value", combine="OrNullIf", when=f"lower(metric_name) = '{metric}'")

    pre_flt = list(prewhere_filters) if prewhere_filters is not None else []
    rem_flt = list(where_filters) if where_filters is not None else list(filter_clauses)
    err_pre_flt = list(errors_prewhere_filters) if errors_prewhere_filters is not None else pre_flt
    err_rem_flt = list(errors_where_filters) if errors_where_filters is not None else rem_flt
    err_filter_clauses = [*err_pre_flt, *err_rem_flt]
    filter_sql = " AND ".join(filter_clauses)
    err_filter_sql = " AND ".join(err_filter_clauses)
    rem_sql = " AND ".join(rem_flt)
    err_rem_sql = " AND ".join(err_rem_flt)

    if live_ch:

        def pk(read: _RumSample) -> list[str]:
            return [read.pk_clause] if read.windows else []

        vitals_prewhere = prewhere_scope("rum_vitals", _PAGE_VITALS, *pk(vitals_read), *pre_flt)
        ttlb_prewhere = prewhere_scope("rum_vitals", "metric_name = 'ttlb'", *pk(ttlb_read), *pre_flt)
        errors_prewhere = prewhere_scope("rum_errors", *pk(errors_read), *err_pre_flt)
        vitals_where_clause = f" WHERE {rem_sql}" if rem_sql else ""
        errors_where_clause = f" WHERE {err_rem_sql}" if err_rem_sql else ""
        ttlb_req_where_clause = f" WHERE {rem_sql} AND req_id != ''" if rem_sql else " WHERE req_id != ''"
    else:
        vitals_prewhere = prewhere_scope("rum_vitals")
        ttlb_prewhere = prewhere_scope("rum_vitals")
        errors_prewhere = prewhere_scope("rum_errors")
        vitals_where = f"{_PAGE_VITALS} AND {filter_sql}" if filter_sql else _PAGE_VITALS
        ttlb_where = f"metric_name = 'ttlb' AND {filter_sql}" if filter_sql else "metric_name = 'ttlb'"
        vitals_where_clause = f" WHERE {vitals_where}"
        errors_where_clause = f" WHERE {err_filter_sql}" if err_filter_sql else ""
        ttlb_req_where_clause = f" WHERE {ttlb_where} AND req_id != ''"

    req_table = request_facts_read_table()
    req_is_v2 = req_table == REQUEST_FACTS_V2_TABLE
    req_edge_scope = " AND ".join(visible_fact_clauses("request", table=req_table))
    req_edge_pk_scope, req_edge_batch_fence = _split_visible_fact_clauses("request", table=req_table)
    ttlb_pk_scope, ttlb_batch_fence = _split_visible_fact_clauses("rum_vitals")
    ttlb_slowest_prewhere = (
        " AND ".join(
            [
                ttlb_pk_scope,
                "event_timestamp >= {start:DateTime64(3, 'UTC')}",
                "event_timestamp < {end:DateTime64(3, 'UTC')}",
                "metric_name = 'ttlb'",
                *([ttlb_read.pk_clause] if ttlb_read.windows else []),
                *pre_flt,
            ]
        )
        if live_ch
        else ttlb_prewhere
    )
    ttlb_slowest_where_parts = [p for p in (ttlb_batch_fence, rem_sql) if p]
    ttlb_slowest_where_clause = f" WHERE {' AND '.join(ttlb_slowest_where_parts)}" if ttlb_slowest_where_parts else ""
    req_edge_pk = f"AND {req_pk_clause} " if (live_ch and req_pk_clause != "1") else ""
    req_edge_subquery_filter = (
        "AND _cf_rid != '' "
        f"AND _cf_rid IN (SELECT req_id FROM rum_vitals_facts PREWHERE {ttlb_prewhere}"
        f"{ttlb_req_where_clause})"
    )
    req_edge_ttlb_subquery_filter = "AND _cf_rid != '' AND _cf_rid IN (SELECT req_id FROM ttlb_rows WHERE req_id != '')"

    def _req_edge_cte(
        rid_filter: str,
        *,
        use_param_bounds: bool = False,
        clamp_bounds: bool = False,
        split_batch_fence: bool = False,
        prune_hours: bool = False,
    ) -> str:
        req_asn_expr = "ifNull(toString(any(`_cf_asn`)), '')" if req_is_v2 else "any(_cf_asn)"
        if use_param_bounds:
            time_bounds = (
                "AND event_timestamp >= {req_edge_start:DateTime64(3, 'UTC')} "
                "AND event_timestamp < {req_edge_end:DateTime64(3, 'UTC')} "
            )
        elif clamp_bounds:
            time_bounds = (
                "AND event_timestamp >= greatest("
                "{req_edge_min_bound:DateTime64(3, 'UTC')}, "
                "coalesce((SELECT minOrNull(event_timestamp) - INTERVAL 5 MINUTE FROM ttlb_rows WHERE req_id != ''), "
                "toDateTime64('2999-01-01 00:00:00', 3, 'UTC'))) "
                "AND event_timestamp < least("
                "{req_edge_max_bound:DateTime64(3, 'UTC')}, "
                "coalesce((SELECT maxOrNull(event_timestamp) + INTERVAL 2 MINUTE FROM ttlb_rows WHERE req_id != ''), "
                "toDateTime64('1970-01-01 00:00:00', 3, 'UTC'))) "
            )
        else:
            time_bounds = (
                "AND event_timestamp >= coalesce("
                "(SELECT minOrNull(event_timestamp) - INTERVAL 5 MINUTE FROM ttlb_rows WHERE req_id != ''), "
                "toDateTime64('2999-01-01 00:00:00', 3, 'UTC')) "
                "AND event_timestamp < coalesce("
                "(SELECT maxOrNull(event_timestamp) + INTERVAL 2 MINUTE FROM ttlb_rows WHERE req_id != ''), "
                "toDateTime64('1970-01-01 00:00:00', 3, 'UTC')) "
            )
        scope = req_edge_pk_scope if split_batch_fence else req_edge_scope
        hour_filter = _REQ_EDGE_HOUR_PRUNE_SQL if prune_hours else ""
        where_clause = f"WHERE {req_edge_batch_fence} " if (split_batch_fence and req_edge_batch_fence) else ""
        return (
            f"req_edge AS (SELECT _cf_rid AS rid, any({_req_elapsed_expr(req_is_v2)}) / 1000.0 AS edge_ms, "
            f"{req_asn_expr} AS req_asn FROM {req_table} PREWHERE {scope} "
            f"{time_bounds}"
            f"{req_edge_pk}"
            f"{hour_filter}"
            f"{rid_filter} "
            f"{where_clause}"
            "GROUP BY _cf_rid)"
        )

    req_edge_cte = _req_edge_cte(req_edge_subquery_filter)

    def _slowest_agg_clauses(*, unit_weight: bool, with_edge: bool) -> tuple[str, str]:
        sampled = rum_stride > 1
        req_expr = "count()" if unit_weight else "sum(w)"
        if sampled:
            mv_sum_expr = "sum(metric_value * w)"
            mv_cnt_expr = "sum(w)"
            mv_q_state = "quantilesTDigestWeightedState(0.5, 0.95, 0.99)(metric_value, toUInt64(round(w)))"
            mv_q_merge = "quantilesTDigestWeightedMerge(0.5, 0.95, 0.99)(mv_q_s)"
        else:
            mv_sum_expr = "sum(metric_value)"
            mv_cnt_expr = "count()"
            mv_q_state = "quantilesExactInclusiveState(0.5, 0.95, 0.99)(metric_value)"
            mv_q_merge = "quantilesExactInclusiveMerge(0.5, 0.95, 0.99)(mv_q_s)"
        req_final = "toUInt64(sum(req_w))" if unit_weight else "toUInt64(round(sum(req_w)))"
        pre_parts = [
            f"{req_expr} AS req_w",
            f"{mv_sum_expr} AS mv_sum",
            f"{mv_cnt_expr} AS mv_cnt",
            f"{mv_q_state} AS mv_q_s",
        ]
        final_parts = [
            f"{req_final} AS requests",
            "sum(mv_sum) / nullIf(sum(mv_cnt), 0) AS avg_ms",
            f"{mv_q_merge} AS mv_q",
            "mv_q[1] AS p50_ms",
            "mv_q[2] AS p95_ms",
            "mv_q[3] AS p99_ms",
        ]
        if with_edge:
            edge_cnt_expr = "countIf(edge_ms IS NOT NULL)" if unit_weight else "sumIf(w, edge_ms IS NOT NULL)"
            if sampled:
                edge_sum_expr = "sumIf(edge_ms * w, edge_ms IS NOT NULL)"
                edge_den_expr = "sumIf(w, edge_ms IS NOT NULL)"
                edge_q_state = (
                    "quantilesTDigestWeightedStateIf(0.5, 0.95, 0.99)"
                    "(assumeNotNull(edge_ms), toUInt64(round(w)), edge_ms IS NOT NULL)"
                )
                edge_q_merge = "quantilesTDigestWeightedMerge(0.5, 0.95, 0.99)(edge_q_s)"
            else:
                edge_sum_expr = "sumIf(edge_ms, edge_ms IS NOT NULL)"
                edge_den_expr = "countIf(edge_ms IS NOT NULL)"
                edge_q_state = (
                    "quantilesExactInclusiveStateIf(0.5, 0.95, 0.99)(assumeNotNull(edge_ms), edge_ms IS NOT NULL)"
                )
                edge_q_merge = "quantilesExactInclusiveMerge(0.5, 0.95, 0.99)(edge_q_s)"
            edge_final = "toUInt64(sum(edge_cnt))" if unit_weight else "toUInt64(round(sum(edge_cnt)))"
            pre_parts.extend(
                [
                    f"{edge_cnt_expr} AS edge_cnt",
                    f"{edge_sum_expr} AS edge_sum",
                    f"{edge_den_expr} AS edge_den",
                    f"{edge_q_state} AS edge_q_s",
                ]
            )
            final_parts.extend(
                [
                    f"{edge_final} AS matched_requests",
                    "if(sum(edge_den) > 0, sum(edge_sum) / sum(edge_den), CAST(NULL AS Nullable(Float64))) AS edge_avg_ms",
                    f"{edge_q_merge} AS edge_q",
                    "if(matched_requests > 0, edge_q[1], CAST(NULL AS Nullable(Float64))) AS edge_p50_ms",
                    "if(matched_requests > 0, edge_q[2], CAST(NULL AS Nullable(Float64))) AS edge_p95_ms",
                    "if(matched_requests > 0, edge_q[3], CAST(NULL AS Nullable(Float64))) AS edge_p99_ms",
                ]
            )
        else:
            final_parts.extend(
                [
                    "toUInt64(0) AS matched_requests",
                    "CAST(NULL AS Nullable(Float64)) AS edge_avg_ms",
                    "CAST(NULL AS Nullable(Float64)) AS edge_p50_ms",
                    "CAST(NULL AS Nullable(Float64)) AS edge_p95_ms",
                    "CAST(NULL AS Nullable(Float64)) AS edge_p99_ms",
                ]
            )
        return ", ".join(pre_parts), ", ".join(final_parts)

    def _slowest_from_preagg(pre_agg_select: str) -> str:
        return (
            "FROM ("
            f"SELECT resource_url, asn_key, {pre_agg_select} "
            "FROM ttlb_joined "
            "WHERE resource_url != '' OR (asn_key != '' AND asn_key != '0') "
            "GROUP BY resource_url, asn_key) "
            "ARRAY JOIN [('url', if(resource_url != '', resource_url, '')), "
            "('asn', if(asn_key != '' AND asn_key != '0', asn_key, ''))] AS kind_k "
            "WHERE kind_k.2 != '' "
            "GROUP BY kind_k.1, kind_k.2 "
            "ORDER BY kind ASC, p50_ms DESC, p95_ms DESC, requests DESC "
            "LIMIT 20 BY kind"
        )

    identity = _BEACON_IDENTITY
    beacon_expr = _BEACON_HASH if live_ch else identity
    beacon_col = "beacon_h" if live_ch else "beacon_id"
    hourly = end - start <= timedelta(hours=48)
    bucket_sql = "toStartOfHour(event_timestamp, 'UTC')" if hourly else "toStartOfDay(event_timestamp, 'UTC')"
    pageview = "src = 'vitals' AND metric_name NOT LIKE 'event_%'"
    interaction = "src = 'vitals' AND metric_name LIKE 'event_%'"
    is_vital, is_error = "src = 'vitals'", "src = 'errors'"
    page_load = "metric_name = 'page_load'"

    vitals_good = (
        "metric_rating = 'good' OR (metric_rating = '' AND multiIf("
        "lower(metric_name) = 'lcp', metric_value <= 2500, "
        "lower(metric_name) = 'cls', metric_value <= 0.1, "
        "lower(metric_name) = 'inp', metric_value <= 200, "
        "lower(metric_name) = 'fcp', metric_value <= 1800, "
        "lower(metric_name) = 'ttfb', metric_value <= 800, 0))"
    )
    vitals_ni = (
        "metric_rating IN ('needs-improvement', 'needs_improvement') OR ("
        "metric_rating = '' AND multiIf("
        "lower(metric_name) = 'lcp', metric_value > 2500 AND metric_value <= 4000, "
        "lower(metric_name) = 'cls', metric_value > 0.1 AND metric_value <= 0.25, "
        "lower(metric_name) = 'inp', metric_value > 200 AND metric_value <= 500, "
        "lower(metric_name) = 'fcp', metric_value > 1800 AND metric_value <= 3000, "
        "lower(metric_name) = 'ttfb', metric_value > 800 AND metric_value <= 1800, 0))"
    )
    vitals_poor = (
        "metric_rating = 'poor' OR (metric_rating = '' AND multiIf("
        "lower(metric_name) = 'lcp', metric_value > 4000, "
        "lower(metric_name) = 'cls', metric_value > 0.25, "
        "lower(metric_name) = 'inp', metric_value > 500, "
        "lower(metric_name) = 'fcp', metric_value > 3000, "
        "lower(metric_name) = 'ttfb', metric_value > 1800, 0))"
    )
    vitals_sql = (
        f"/* rum_analytics_vitals */ SELECT lower(metric_name) AS metric_name, "
        f"{quantile(0.75, 'metric_value', weight=vitals_read.weight, combine='OrNull')} as p75, "
        f"sum({vitals_read.weight}) as total, "
        f"sumIf({vitals_read.weight}, {vitals_good}) as good, "
        f"sumIf({vitals_read.weight}, {vitals_ni}) as ni, "
        f"sumIf({vitals_read.weight}, {vitals_poor}) as poor "
        f"FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause} GROUP BY metric_name"
    )
    need_rate_probe = live_ch and rum_stride == 1 and not ran_sample_probe
    rate_probe_sql = ""
    rate_probe_key: str | None = None
    if need_rate_probe:
        vitals_rate_prewhere = prewhere_scope("rum_vitals", *pre_flt)
        rate_probe_sql = (
            "/* rum_analytics_sample_rate_probe */ SELECT kind FROM ("
            f"(SELECT if(metric_name = 'ttlb', 'ttlb', 'vitals') AS kind "
            f"FROM rum_vitals_facts PREWHERE {vitals_rate_prewhere} "
            "AND sample_rate > 0 AND sample_rate < 1"
            f"{f' WHERE {rem_sql}' if rem_sql else ''} GROUP BY kind) "
            "UNION ALL "
            f"(SELECT 'errors' AS kind FROM rum_error_facts PREWHERE {errors_prewhere} "
            "AND sample_rate > 0 AND sample_rate < 1"
            f"{f' WHERE {err_rem_sql}' if err_rem_sql else ''} LIMIT 1))"
        )
        if _HS_RUM_CACHE_TTL > 0:
            rate_digest = digest_cache_key(
                {
                    "ep": "hs_rum_sample_rate_probe",
                    "cid": client_cache_token(service.client),
                    "wm": _probe_wm_key(),
                    "s": normalize_cache_bound(start),
                    "e": normalize_cache_bound(end),
                    "f": sorted(filter_clauses),
                    "ef": sorted(err_filter_clauses),
                    "fp": sorted((k, repr(v)) for k, v in filter_params.items()),
                },
                {"name": service.service_id, "service_id": service.service_id},
            )
            rate_probe_key = f"{service.service_id}:{rate_digest}"

    exceptions_sql = (
        f"/* rum_analytics_exceptions */ SELECT error_message, error_file, error_line, error_col, "
        f"toUInt64(round(sum({errors_read.weight}))) AS count "
        f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_clause} "
        f"GROUP BY error_message, error_file, error_line, error_col "
        f"ORDER BY count DESC, error_message, error_file, error_line, error_col LIMIT 3"
    )
    ttlb_where_clause = f" WHERE {rem_sql}" if live_ch and rem_sql else ("" if live_ch else f" WHERE {ttlb_where}")

    if live_ch:
        ctx = contextvars.copy_context
        # An error often shares its beacon with page views. Outside the ranges those were read from,
        # it would count that beacon again, on top of the sampled ones standing for it.
        error_beacon_w = f"if({vitals_read.pk_clause}, {vitals_read.weight}, 0)" if vitals_read.windows else "w"
        events_folded = (
            f"WITH events AS ("
            f"SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, 'vitals' AS src, "
            f"metric_name, lower(metric_name) AS metric_name_l, metric_value, metric_rating, "
            f"browser, os, device, pathname, {vitals_read.weight} AS w, w AS beacon_w "
            f"FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause} "
            f"UNION ALL "
            f"SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, 'errors' AS src, "
            f"'' AS metric_name, '' AS metric_name_l, CAST(NULL AS Nullable(Float64)) AS metric_value, "
            f"'' AS metric_rating, '' AS browser, '' AS os, '' AS device, pathname, {errors_read.weight} AS w, "
            f"{error_beacon_w} AS beacon_w "
            f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_clause}) "
        )

        def _build_counts_trends_pages_sql(v_sub_sampled: bool, e_sub_sampled: bool) -> str:
            events_uniform_rate = not v_sub_sampled and not e_sub_sampled
            vitals_unit_weight = rum_stride == 1 and not v_sub_sampled
            uniform_v = _uniform_day_weight(vitals_read) if (rum_stride > 1 and events_uniform_rate) else None
            uniform_e = _uniform_day_weight(errors_read) if (rum_stride > 1 and events_uniform_rate) else None
            uniform_scalar_sampled = rum_stride > 1 and uniform_v is not None and uniform_e is not None

            if rum_stride > 1 and events_uniform_rate and not uniform_scalar_sampled and not hourly:

                def _day_weighted_beacons(cond: str, col: str) -> str:
                    return f"toFloat64(uniqCombined64If({beacon_col}, {cond})) * anyIf({col}, {cond})"

                def _vital_p75_state(cond: str) -> str:
                    return f"quantileTDigestWeightedOrNullStateIf(0.75)(metric_value, toUInt64(round(w)), {cond})"

                lcp_s, cls_s, fcp_s, ttfb_s = (
                    _vital_p75_state(f"metric_name_l = '{m}'") for m in ("lcp", "cls", "fcp", "ttfb")
                )

                return (
                    events_folded.rstrip() + ", day_path AS ("
                    "SELECT multiIf("
                    "grouping(pathname) = 0, 'page', "
                    "grouping(metric_name_l) = 0, 'vital', "
                    "grouping(browser) = 0, 'env_browser', "
                    "grouping(os) = 0, 'env_os', "
                    "grouping(device) = 0, 'env_device', "
                    "'day') AS inner_kind, "
                    "bucket_col, "
                    "multiIf("
                    "grouping(pathname) = 0, pathname, "
                    "grouping(metric_name_l) = 0, metric_name_l, "
                    "grouping(browser) = 0, browser, "
                    "grouping(os) = 0, os, "
                    "grouping(device) = 0, device, "
                    "'') AS dim_key, "
                    f"{_day_weighted_beacons('beacon_w > 0', 'beacon_w')} AS day_beacons, "
                    f"{_day_weighted_beacons(is_vital, 'w')} AS day_views, "
                    f"{_day_weighted_beacons(pageview, 'w')} AS day_pageviews, "
                    f"{_day_weighted_beacons(interaction, 'w')} AS day_interactions, "
                    f"{_day_weighted_beacons(is_error, 'w')} AS day_errors, "
                    "max(w > 1) AS day_sampled, "
                    f"sumIf(metric_value * w, {page_load}) AS load_num, "
                    f"sumIf(w, {page_load}) AS load_den, "
                    f"{_vital_p75_state(is_vital)} AS v_p75_s, "
                    f"sumIf(w, {is_vital}) AS v_total, "
                    f"sumIf(w, {is_vital} AND ({vitals_good})) AS v_good, "
                    f"sumIf(w, {is_vital} AND ({vitals_ni})) AS v_ni, "
                    f"sumIf(w, {is_vital} AND ({vitals_poor})) AS v_poor, "
                    f"{lcp_s} AS lcp_s, "
                    f"{cls_s} AS cls_s, "
                    f"{fcp_s} AS fcp_s, "
                    f"{ttfb_s} AS ttfb_s "
                    "FROM events GROUP BY GROUPING SETS ("
                    "(bucket_col), (bucket_col, pathname), "
                    "(bucket_col, src, metric_name_l), (bucket_col, src, browser), "
                    "(bucket_col, src, os), (bucket_col, src, device)) "
                    "HAVING inner_kind IN ('day', 'page') OR countIf(src = 'vitals') > 0) "
                    "/* rum_analytics_counts_trends_pages */ "
                    "SELECT kind, bucket, path, beacons, views, pageviews, interactions, errors, "
                    "sampled, avg_load, lcp, cls, fcp, ttfb, v_p75, v_total, v_good, v_ni, v_poor, "
                    "error_rate, page_rn FROM ("
                    "SELECT multiIf(g_b = 0, 'trend', inner_kind = 'day', 'count', inner_kind) AS kind, "
                    "bucket, path, beacons, views, pageviews, interactions, errors, "
                    "sampled, avg_load, lcp, cls, fcp, ttfb, v_p75, v_total, v_good, v_ni, v_poor, "
                    "errors * 100.0 / nullIf(views + errors, 0) AS error_rate, "
                    "row_number() OVER (PARTITION BY multiIf(g_b = 0, 'trend', inner_kind = 'day', 'count', inner_kind) "
                    "ORDER BY errors * 100.0 / nullIf(views + errors, 0) DESC, avg_load DESC, path ASC) AS page_rn "
                    "FROM ("
                    "SELECT grouping(bucket_col) AS g_b, inner_kind, "
                    "bucket_col AS bucket, dim_key AS path, "
                    "toUInt64(round(sum(day_beacons))) AS beacons, "
                    "toUInt64(round(sum(day_views))) AS views, "
                    "toUInt64(round(sum(day_pageviews))) AS pageviews, "
                    "toUInt64(round(sum(day_interactions))) AS interactions, "
                    "toUInt64(round(sum(day_errors))) AS errors, "
                    "max(day_sampled) > 0 AS sampled, "
                    "sum(load_num) / nullIf(sum(load_den), 0) AS avg_load, "
                    "quantileTDigestWeightedOrNullMerge(0.75)(lcp_s) AS lcp, "
                    "quantileTDigestWeightedOrNullMerge(0.75)(cls_s) AS cls, "
                    "quantileTDigestWeightedOrNullMerge(0.75)(fcp_s) AS fcp, "
                    "quantileTDigestWeightedOrNullMerge(0.75)(ttfb_s) AS ttfb, "
                    "quantileTDigestWeightedOrNullMerge(0.75)(v_p75_s) AS v_p75, "
                    "sum(v_total) AS v_total, "
                    "sum(v_good) AS v_good, "
                    "sum(v_ni) AS v_ni, "
                    "sum(v_poor) AS v_poor "
                    "FROM day_path "
                    "GROUP BY GROUPING SETS ((inner_kind, bucket_col), (inner_kind, dim_key)) "
                    "HAVING (g_b = 0 AND inner_kind = 'day') OR (g_b = 1 AND (inner_kind != 'day' OR dim_key = ''))) "
                    "WHERE inner_kind != 'page' OR views > 0) "
                    "WHERE kind != 'page' OR page_rn <= 5 "
                    "ORDER BY kind ASC, bucket ASC, page_rn ASC"
                )

            def _event_beacons(
                cond: str = "1",
                *,
                weight: str = "w",
                scale: float | None = None,
                unit: bool = False,
            ) -> str:
                if (rum_stride == 1 and events_uniform_rate) or unit:
                    return _distinct_beacons(cond, identity=beacon_col)
                if uniform_scalar_sampled and scale is not None:
                    return _scaled_beacons(cond, scale, identity=beacon_col)
                return _weighted_beacons(cond, identity=beacon_col, weight=weight)

            def _vital_p75_l(metric: str) -> str:
                return quantile(0.75, "metric_value", combine="OrNullIf", when=f"metric_name_l = '{metric}'")

            vitals_good_l = vitals_good.replace("lower(metric_name)", "metric_name_l")
            vitals_ni_l = vitals_ni.replace("lower(metric_name)", "metric_name_l")
            vitals_poor_l = vitals_poor.replace("lower(metric_name)", "metric_name_l")
            errors_unit_weight = rum_stride == 1 and not e_sub_sampled
            if vitals_unit_weight and errors_unit_weight:
                # Materialize vitals once so beacon hashing, publication fencing, and rating
                # classification run a single time while each output builds only its needed states.
                rating_code = (
                    "multiIf("
                    "metric_rating = 'good', 1, "
                    "metric_rating IN ('needs-improvement', 'needs_improvement'), 2, "
                    "metric_rating = 'poor', 3, "
                    "metric_rating != '', 0, "
                    "metric_name_l = 'lcp', multiIf(metric_value <= 2500, 1, metric_value <= 4000, 2, metric_value > 4000, 3, 0), "
                    "metric_name_l = 'cls', multiIf(metric_value <= 0.1, 1, metric_value <= 0.25, 2, metric_value > 0.25, 3, 0), "
                    "metric_name_l = 'inp', multiIf(metric_value <= 200, 1, metric_value <= 500, 2, metric_value > 500, 3, 0), "
                    "metric_name_l = 'fcp', multiIf(metric_value <= 1800, 1, metric_value <= 3000, 2, metric_value > 3000, 3, 0), "
                    "metric_name_l = 'ttfb', multiIf(metric_value <= 800, 1, metric_value <= 1800, 2, metric_value > 1800, 3, 0), "
                    "0)"
                )
                return (
                    "WITH "
                    "vitals_base AS MATERIALIZED ("
                    f"SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, "
                    "metric_name_l, metric_name = 'page_load' AS is_pl, "
                    f"startsWith(metric_name, 'event_') AS is_ev, metric_value, {rating_code} AS rc, "
                    "browser, os, device, pathname "
                    "FROM (SELECT event_timestamp, req_id, request_event_id, client_id, event_id, "
                    "metric_name, lower(metric_name) AS metric_name_l, metric_value, metric_rating, "
                    f"browser, os, device, pathname FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause})), "
                    "vit_tv AS MATERIALIZED ("
                    f"SELECT bucket_col, uniqCombined64State({beacon_col}) AS v_s, "
                    f"uniqCombined64StateIf({beacon_col}, NOT is_ev) AS pv_s, "
                    f"uniqCombined64StateIf({beacon_col}, is_ev) AS in_s "
                    "FROM vitals_base GROUP BY bucket_col), "
                    "err_agg AS MATERIALIZED ("
                    f"SELECT grouping(bucket_col) AS gb, grouping(pathname) AS gp, bucket_col, pathname, "
                    f"uniqCombined64State({beacon_col}) AS e_s "
                    f"FROM (SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, pathname "
                    f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_clause}) "
                    "GROUP BY GROUPING SETS ((bucket_col), (pathname), ())) "
                    "/* rum_analytics_counts_trends_pages */ "
                    "SELECT 'beacons' AS kind, toDateTime('1970-01-01 00:00:00', 'UTC') AS bucket, '' AS path, "
                    "toUInt64(uniqCombined64Merge(s)) AS beacons, toUInt64(0) AS views, toUInt64(0) AS pageviews, "
                    "toUInt64(0) AS interactions, toUInt64(0) AS errors, toUInt8(0) AS sampled, "
                    "CAST(NULL AS Nullable(Float64)) AS avg_load, CAST(NULL AS Nullable(Float64)) AS lcp, "
                    "CAST(NULL AS Nullable(Float64)) AS cls, CAST(NULL AS Nullable(Float64)) AS v_p75, "
                    "toFloat64(0) AS v_total, toFloat64(0) AS v_good, toFloat64(0) AS v_ni, toFloat64(0) AS v_poor "
                    "FROM (SELECT v_s AS s FROM vit_tv UNION ALL SELECT e_s AS s FROM err_agg WHERE gb = 1 AND gp = 1) "
                    "UNION ALL "
                    "SELECT if(grouping(bucket_col) = 0, 'trend_v', 'count_v'), bucket_col, '', "
                    "toUInt64(0), toUInt64(uniqCombined64Merge(v_s)), toUInt64(uniqCombined64Merge(pv_s)), "
                    "toUInt64(uniqCombined64Merge(in_s)), toUInt64(0), toUInt8(0), "
                    "CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "toFloat64(0), toFloat64(0), toFloat64(0), toFloat64(0) "
                    "FROM vit_tv GROUP BY GROUPING SETS ((bucket_col), ()) "
                    "UNION ALL "
                    "SELECT if(grouping(bucket_col) = 0, 'trend_q', 'vital'), bucket_col, metric_name_l, "
                    "toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), toUInt8(0), "
                    "CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "CAST(NULL AS Nullable(Float64)), quantileExactInclusiveOrNullMerge(0.75)(q_s), "
                    "sum(tot), sum(gd), sum(ni), sum(pr) "
                    "FROM (SELECT bucket_col, metric_name_l, "
                    "quantileExactInclusiveOrNullState(0.75)(metric_value) AS q_s, "
                    "toFloat64(count()) AS tot, toFloat64(countIf(rc = 1)) AS gd, "
                    "toFloat64(countIf(rc = 2)) AS ni, toFloat64(countIf(rc = 3)) AS pr "
                    "FROM vitals_base GROUP BY bucket_col, metric_name_l) "
                    "GROUP BY GROUPING SETS ((bucket_col, metric_name_l), (metric_name_l)) "
                    "UNION ALL "
                    "SELECT 'page_v', toDateTime('1970-01-01 00:00:00', 'UTC'), pathname, "
                    f"toUInt64(0), toUInt64(uniqCombined64({beacon_col})), toUInt64(0), toUInt64(0), toUInt64(0), "
                    "toUInt8(0), avgOrNullIf(metric_value, is_pl), "
                    "quantileExactInclusiveOrNullIf(0.75)(metric_value, metric_name_l = 'lcp'), "
                    "quantileExactInclusiveOrNullIf(0.75)(metric_value, metric_name_l = 'cls'), "
                    "CAST(NULL AS Nullable(Float64)), toFloat64(0), toFloat64(0), toFloat64(0), toFloat64(0) "
                    "FROM vitals_base GROUP BY pathname "
                    "UNION ALL "
                    "SELECT multiIf(gb = 0, 'trend_e', gp = 0, 'page_e', 'count_e'), bucket_col, "
                    "if(gp = 0, pathname, ''), toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), "
                    "toUInt64(finalizeAggregation(e_s)), toUInt8(0), CAST(NULL AS Nullable(Float64)), "
                    "CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "CAST(NULL AS Nullable(Float64)), toFloat64(0), toFloat64(0), toFloat64(0), toFloat64(0) "
                    "FROM err_agg "
                    "UNION ALL "
                    "SELECT multiIf(grouping(browser) = 0, 'env_browser', grouping(os) = 0, 'env_os', 'env_device'), "
                    "toDateTime('1970-01-01 00:00:00', 'UTC'), "
                    "multiIf(grouping(browser) = 0, browser, grouping(os) = 0, os, device), "
                    f"toUInt64(0), toUInt64(uniqCombined64({beacon_col})), toUInt64(0), toUInt64(0), toUInt64(0), "
                    "toUInt8(0), CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "CAST(NULL AS Nullable(Float64)), CAST(NULL AS Nullable(Float64)), "
                    "toFloat64(0), toFloat64(0), toFloat64(0), toFloat64(0) "
                    "FROM vitals_base GROUP BY GROUPING SETS ((browser), (os), (device)) "
                    "SETTINGS enable_materialized_cte = 1"
                )

            pageview_l = "src = 'vitals' AND NOT is_ev"
            interaction_l = "src = 'vitals' AND is_ev"
            vitals_w_expr = "toFloat64(1)" if vitals_unit_weight else vitals_read.weight
            errors_w_expr = "toFloat64(1)" if errors_unit_weight else errors_read.weight
            vital_total_expr = "toFloat64(count())" if vitals_unit_weight else "toFloat64(sum(w))"
            vital_w_sel = "" if vitals_unit_weight else f", {vitals_read.weight} AS w"
            vital_good_expr = (
                f"toFloat64(countIf({vitals_good_l}))"
                if vitals_unit_weight
                else f"toFloat64(sumIf(w, {vitals_good_l}))"
            )
            vital_ni_expr = (
                f"toFloat64(countIf({vitals_ni_l}))" if vitals_unit_weight else f"toFloat64(sumIf(w, {vitals_ni_l}))"
            )
            vital_poor_expr = (
                f"toFloat64(countIf({vitals_poor_l}))"
                if vitals_unit_weight
                else f"toFloat64(sumIf(w, {vitals_poor_l}))"
            )
            env_w_sel = "" if vitals_unit_weight else f", {vitals_read.weight} AS w"
            events_ctp_folded = (
                f"WITH events AS ("
                f"SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, 'vitals' AS src, "
                f"metric_name, lower(metric_name) AS metric_name_l, startsWith(metric_name, 'event_') AS is_ev, "
                f"metric_value, pathname, {vitals_w_expr} AS w, w AS beacon_w "
                f"FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause} "
                f"UNION ALL "
                f"SELECT {bucket_sql} AS bucket_col, {beacon_expr} AS {beacon_col}, 'errors' AS src, "
                f"'' AS metric_name, '' AS metric_name_l, toUInt8(0) AS is_ev, "
                f"CAST(NULL AS Nullable(Float64)) AS metric_value, pathname, {errors_w_expr} AS w, "
                f"{error_beacon_w} AS beacon_w "
                f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_clause}) "
            )
            beacon_scale = (uniform_v if vitals_read.windows else uniform_e) if uniform_scalar_sampled else None
            # Keep vitals and env_* in separate branches so GROUPING SETS only builds
            # uniqCombined64/quantileExactInclusive states for the groups that read them.
            return (
                events_ctp_folded + "/* rum_analytics_counts_trends_pages */ "
                "SELECT kind, bucket, path, beacons, views, pageviews, interactions, errors, "
                "sampled, avg_load, lcp, cls, fcp, ttfb, v_p75, v_total, v_good, v_ni, v_poor, "
                "error_rate, page_rn FROM ("
                "SELECT kind, bucket, path, beacons, views, pageviews, interactions, errors, "
                "sampled, avg_load, lcp, cls, fcp, ttfb, v_p75, v_total, v_good, v_ni, v_poor, "
                "errors * 100.0 / nullIf(views + errors, 0) AS error_rate, "
                "row_number() OVER (PARTITION BY kind "
                "ORDER BY errors * 100.0 / nullIf(views + errors, 0) DESC, avg_load DESC, path ASC) AS page_rn "
                "FROM ("
                "SELECT multiIf(grouping(bucket_col) = 0, 'trend', grouping(pathname) = 0, 'page', 'count') AS kind, "
                "bucket_col AS bucket, "
                "if(grouping(pathname) = 0, pathname, '') AS path, "
                f"{_event_beacons('beacon_w > 0' if uniform_scalar_sampled else '1', weight='beacon_w', scale=beacon_scale)} AS beacons, "
                f"{_event_beacons(is_vital, scale=uniform_v, unit=vitals_unit_weight)} AS views, "
                f"{_event_beacons(pageview_l, scale=uniform_v, unit=vitals_unit_weight)} AS pageviews, "
                f"{_event_beacons(interaction_l, scale=uniform_v, unit=vitals_unit_weight)} AS interactions, "
                f"{_event_beacons(is_error, scale=uniform_e, unit=errors_unit_weight)} AS errors, "
                "toUInt8(countIf(w > 1) > 0) AS sampled, "
                f"{average('metric_value', when=page_load)} AS avg_load, "
                f"{_vital_p75_l('lcp')} AS lcp, "
                f"{_vital_p75_l('cls')} AS cls, "
                f"{_vital_p75_l('fcp')} AS fcp, "
                f"{_vital_p75_l('ttfb')} AS ttfb, "
                "CAST(NULL AS Nullable(Float64)) AS v_p75, "
                "toFloat64(0) AS v_total, toFloat64(0) AS v_good, toFloat64(0) AS v_ni, toFloat64(0) AS v_poor "
                "FROM events GROUP BY GROUPING SETS ((bucket_col), (pathname), ()) "
                "UNION ALL "
                "SELECT 'vital' AS kind, toDateTime('1970-01-01 00:00:00', 'UTC') AS bucket, metric_name_l AS path, "
                "toUInt64(0) AS beacons, toUInt64(0) AS views, toUInt64(0) AS pageviews, "
                "toUInt64(0) AS interactions, toUInt64(0) AS errors, toUInt8(0) AS sampled, "
                "CAST(NULL AS Nullable(Float64)) AS avg_load, CAST(NULL AS Nullable(Float64)) AS lcp, "
                "CAST(NULL AS Nullable(Float64)) AS cls, CAST(NULL AS Nullable(Float64)) AS fcp, "
                "CAST(NULL AS Nullable(Float64)) AS ttfb, "
                f"{quantile(0.75, 'metric_value', weight='w', combine='OrNull')} AS v_p75, "
                f"{vital_total_expr} AS v_total, "
                f"{vital_good_expr} AS v_good, "
                f"{vital_ni_expr} AS v_ni, "
                f"{vital_poor_expr} AS v_poor "
                "FROM (SELECT lower(metric_name) AS metric_name_l, metric_value, metric_rating"
                f"{vital_w_sel} FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause}) "
                "GROUP BY metric_name_l "
                "UNION ALL "
                "SELECT multiIf(grouping(browser) = 0, 'env_browser', grouping(os) = 0, 'env_os', 'env_device') AS kind, "
                "toDateTime('1970-01-01 00:00:00', 'UTC') AS bucket, "
                "multiIf(grouping(browser) = 0, browser, grouping(os) = 0, os, device) AS path, "
                "toUInt64(0) AS beacons, "
                f"{_event_beacons('1', scale=uniform_v, unit=vitals_unit_weight)} AS views, "
                "toUInt64(0) AS pageviews, toUInt64(0) AS interactions, toUInt64(0) AS errors, "
                "toUInt8(0) AS sampled, "
                "CAST(NULL AS Nullable(Float64)) AS avg_load, CAST(NULL AS Nullable(Float64)) AS lcp, "
                "CAST(NULL AS Nullable(Float64)) AS cls, CAST(NULL AS Nullable(Float64)) AS fcp, "
                "CAST(NULL AS Nullable(Float64)) AS ttfb, CAST(NULL AS Nullable(Float64)) AS v_p75, "
                "toFloat64(0) AS v_total, toFloat64(0) AS v_good, toFloat64(0) AS v_ni, toFloat64(0) AS v_poor "
                f"FROM (SELECT {beacon_expr} AS {beacon_col}, browser, os, device{env_w_sel} "
                f"FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause}) "
                "GROUP BY GROUPING SETS ((browser), (os), (device))) "
                "WHERE kind != 'page' OR views > 0) "
                "WHERE kind != 'page' OR page_rn <= 5 "
                "ORDER BY kind ASC, bucket ASC, page_rn ASC"
            )

        def _build_slowest_runner(t_sub_sampled: bool) -> Any:
            ttlb_unit_weight = rum_stride == 1 and not t_sub_sampled
            if ttlb_unit_weight:
                ttlb_w_sel = ""
                ttlb_w_join = ""
                ttlb_w_pass = ""
            else:
                ttlb_weight_sql = ttlb_read.weight_expr(sub_sampled=t_sub_sampled, scalar=True)
                ttlb_w_sel = f", {ttlb_weight_sql} AS w"
                ttlb_w_join = ", w"
                ttlb_w_pass = ", v.w AS w"
            no_edge_pre, no_edge_final = _slowest_agg_clauses(unit_weight=ttlb_unit_weight, with_edge=False)
            edge_pre, edge_final = _slowest_agg_clauses(unit_weight=ttlb_unit_weight, with_edge=True)
            slowest_no_edge_sql = (
                f"/* rum_analytics_slowest */ WITH ttlb_joined AS ("
                f"SELECT resource_url, "
                f"if(startsWith(asn, 'AS'), substring(asn, 3), asn) AS asn_key, "
                f"metric_value{ttlb_w_sel} "
                f"FROM rum_vitals_facts PREWHERE {ttlb_slowest_prewhere}{ttlb_slowest_where_clause}) "
                f"SELECT kind_k.1 AS kind, kind_k.2 AS k, {no_edge_final} "
                f"{_slowest_from_preagg(no_edge_pre)}"
            )

            def _build_slowest_sql(
                rid_filter: str,
                *,
                use_param_bounds: bool = False,
                materialize_ttlb: bool = False,
                clamp_bounds: bool = False,
            ) -> str:
                ts_sel = "" if (use_param_bounds and not clamp_bounds and not materialize_ttlb) else "event_timestamp, "
                cte_kw = "ttlb_rows AS MATERIALIZED" if materialize_ttlb else "ttlb_rows AS"
                settings_tail = " SETTINGS enable_materialized_cte = 1" if materialize_ttlb else ""
                return (
                    f"/* rum_analytics_slowest */ WITH {cte_kw} ("
                    f"SELECT {ts_sel}req_id, resource_url, asn, metric_value{ttlb_w_sel} "
                    f"FROM rum_vitals_facts PREWHERE {ttlb_slowest_prewhere}{ttlb_slowest_where_clause}), "
                    f"{_req_edge_cte(rid_filter, use_param_bounds=use_param_bounds, clamp_bounds=clamp_bounds, split_batch_fence=True, prune_hours=materialize_ttlb)}, "
                    f"ttlb_joined AS ("
                    f"SELECT resource_url, "
                    f"if(startsWith(raw_asn, 'AS'), substring(raw_asn, 3), raw_asn) AS asn_key, "
                    f"metric_value{ttlb_w_join}, edge_ms "
                    f"FROM ("
                    f"SELECT v.resource_url AS resource_url, "
                    f"if(v.asn != '', v.asn, ifNull(r.req_asn, '')) AS raw_asn, "
                    f"v.metric_value AS metric_value{ttlb_w_pass}, r.edge_ms AS edge_ms "
                    f"FROM ttlb_rows AS v LEFT JOIN req_edge AS r ON v.req_id != '' AND r.rid = v.req_id)) "
                    f"SELECT kind_k.1 AS kind, kind_k.2 AS k, {edge_final} "
                    f"{_slowest_from_preagg(edge_pre)}"
                    f"{settings_tail}"
                )

            def _run_slowest() -> list[dict[str, Any]]:
                if captured_rids is not None:
                    if not captured_rids:
                        return service.client.execute(slowest_no_edge_sql, params) or []
                    slowest_params = dict(params)
                    use_param_bounds = captured_edge_bounds is not None
                    if captured_edge_bounds is not None:
                        edge_start, edge_end = _clamp_req_edge_bounds(captured_edge_bounds, start, end)
                        slowest_params["req_edge_start"] = edge_start
                        slowest_params["req_edge_end"] = edge_end
                    if len(captured_rids) <= _SLOWEST_RID_PROBE_CAP:
                        rid_placeholders: list[str] = []
                        for idx, rid_val in enumerate(captured_rids):
                            pname = f"rid_{idx}"
                            slowest_params[pname] = rid_val
                            rid_placeholders.append(f"{{{pname}:String}}")
                        return (
                            service.client.execute(
                                _build_slowest_sql(
                                    f"AND _cf_rid IN ({', '.join(rid_placeholders)})",
                                    use_param_bounds=use_param_bounds,
                                    materialize_ttlb=True,
                                ),
                                slowest_params,
                            )
                            or []
                        )
                    return (
                        service.client.execute(
                            _build_slowest_sql(
                                req_edge_ttlb_subquery_filter,
                                use_param_bounds=use_param_bounds,
                                materialize_ttlb=True,
                            ),
                            slowest_params,
                        )
                        or []
                    )
                slowest_params = {
                    **params,
                    "req_edge_min_bound": start - _REQ_EDGE_MAX_MARGIN,
                    "req_edge_max_bound": end + _REQ_EDGE_MAX_MARGIN,
                }
                return (
                    service.client.execute(
                        _build_slowest_sql(
                            req_edge_ttlb_subquery_filter,
                            use_param_bounds=False,
                            materialize_ttlb=True,
                            clamp_bounds=True,
                        ),
                        slowest_params,
                    )
                    or []
                )

            return _run_slowest

        pool: ThreadPoolExecutor | None = None
        exc_fut: Future[Any] | None = None
        ctp_fut: Future[Any] | None = None
        slowest_fut: Future[Any] | None = None
        if need_rate_probe:
            cached_rate = _rum_probe_memo.get(rate_probe_key) if rate_probe_key is not None else None
            if cached_rate is not None:
                sampled_kinds = {str(r.get("kind") or "") for r in (cached_rate.get("rows") or ())}
            else:

                def _fetch_rate_probe() -> list[dict[str, Any]]:
                    if rate_probe_key is not None:
                        return list(
                            _rum_probe_memo.get_or_build(
                                rate_probe_key,
                                "hs_rum_sample_rate_probe",
                                lambda: {
                                    "rows": [dict(r) for r in (service.client.execute(rate_probe_sql, params) or ())]
                                },
                            ).get("rows", [])
                        )
                    return list(service.client.execute(rate_probe_sql, params) or ())

                # Speculate on the unit-weight fast path in parallel with rate_probe; rerun only if sampled.
                spec_ctp_sql = _build_counts_trends_pages_sql(False, False)
                spec_run_slowest = _build_slowest_runner(False)
                pool = ThreadPoolExecutor(max_workers=4)
                try:
                    rate_fut = pool.submit(ctx().run, _fetch_rate_probe)
                    exc_fut = pool.submit(ctx().run, service.client.execute, exceptions_sql, params)
                    ctp_fut = pool.submit(ctx().run, service.client.execute, spec_ctp_sql, params)
                    slowest_fut = pool.submit(ctx().run, spec_run_slowest)
                    sampled_kinds = {str(r.get("kind") or "") for r in rate_fut.result()}
                except BaseException:
                    for fut in (exc_fut, ctp_fut, slowest_fut):
                        if fut is not None:
                            fut.cancel()
                    pool.shutdown(wait=True)
                    raise
            vitals_sub_sampled = "vitals" in sampled_kinds
            errors_sub_sampled = "errors" in sampled_kinds
            ttlb_sub_sampled = "ttlb" in sampled_kinds
            if vitals_sub_sampled or errors_sub_sampled:
                if ctp_fut is not None:
                    ctp_fut.cancel()
                ctp_fut = None
            if ttlb_sub_sampled:
                if slowest_fut is not None:
                    slowest_fut.cancel()
                slowest_fut = None

        try:
            if pool is None:
                pool = ThreadPoolExecutor(max_workers=3)
            if ctp_fut is None:
                counts_trends_pages_sql = _build_counts_trends_pages_sql(vitals_sub_sampled, errors_sub_sampled)
                ctp_fut = pool.submit(ctx().run, service.client.execute, counts_trends_pages_sql, params)
            if exc_fut is None:
                exc_fut = pool.submit(ctx().run, service.client.execute, exceptions_sql, params)
            if slowest_fut is None:
                run_slowest = _build_slowest_runner(ttlb_sub_sampled)
                slowest_fut = pool.submit(ctx().run, run_slowest)
            events_rows = ctp_fut.result()
            error_rows = exc_fut.result()
            slowest_rows = slowest_fut.result()
        except BaseException:
            for fut in (ctp_fut, exc_fut, slowest_fut):
                if fut is not None:
                    fut.cancel()
            raise
        finally:
            if pool is not None:
                pool.shutdown(wait=True)
        count_rows = [r for r in events_rows if r.get("kind") == "count"]
        trend_rows = [r for r in events_rows if r.get("kind") == "trend"]
        if not trend_rows and any(r.get("kind") in ("trend_v", "trend_q", "trend_e") for r in events_rows):
            merged_trends: dict[datetime, dict[str, Any]] = {}
            for r in events_rows:
                kind = r.get("kind")
                if kind not in ("trend_v", "trend_q", "trend_e"):
                    continue
                ts = r["bucket"]
                dt = ts if isinstance(ts, datetime) else range_value(ts)
                norm_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
                entry = merged_trends.setdefault(
                    norm_dt,
                    {
                        "bucket": norm_dt,
                        "views": 0,
                        "pageviews": 0,
                        "interactions": 0,
                        "errors": 0,
                        "lcp": None,
                        "cls": None,
                        "fcp": None,
                        "ttfb": None,
                    },
                )
                if kind == "trend_v":
                    entry["views"] = int(r.get("views") or 0)
                    entry["pageviews"] = int(r.get("pageviews") or 0)
                    entry["interactions"] = int(r.get("interactions") or 0)
                elif kind == "trend_q":
                    metric = str(r.get("path") or "")
                    if metric in ("lcp", "cls", "fcp", "ttfb"):
                        entry[metric] = r.get("v_p75")
                else:
                    entry["errors"] = int(r.get("errors") or 0)
            trend_rows = [merged_trends[k] for k in sorted(merged_trends)]
        page_rows = sorted(
            ({**r, "page_errors": r.get("errors", 0)} for r in events_rows if r.get("kind") == "page"),
            key=lambda r: int(r.get("page_rn") or 0),
        )
        if not page_rows and any(r.get("kind") == "page_v" for r in events_rows):
            page_errors_by_path = {
                str(r.get("path") or ""): int(r.get("errors") or 0) for r in events_rows if r.get("kind") == "page_e"
            }
            folded_pages: list[dict[str, Any]] = []
            for r in events_rows:
                if r.get("kind") != "page_v":
                    continue
                views = int(r.get("views") or 0)
                if views <= 0:
                    continue
                path = str(r.get("path") or "")
                errs = page_errors_by_path.get(path, 0)
                folded_pages.append(
                    {
                        "path": path,
                        "views": views,
                        "page_errors": errs,
                        "avg_load": r.get("avg_load"),
                        "lcp": r.get("lcp"),
                        "cls": r.get("cls"),
                        "error_rate": errs * 100.0 / (views + errs),
                    }
                )
            folded_pages.sort(
                key=lambda r: (
                    -r["error_rate"],
                    r["avg_load"] is None,
                    -(float(r["avg_load"]) if r["avg_load"] is not None else 0.0),
                    r["path"],
                )
            )
            page_rows = folded_pages[:5]
        rows = [
            {
                "metric_name": r["path"],
                "p75": r.get("v_p75"),
                "total": r.get("v_total") or 0,
                "good": r.get("v_good") or 0,
                "ni": r.get("v_ni") or 0,
                "poor": r.get("v_poor") or 0,
            }
            for r in events_rows
            if r.get("kind") == "vital"
        ]
        environment_rows = [
            {
                "env_browser": (r.get("path") or "Unknown") if r["kind"] == "env_browser" else "Unknown",
                "env_os": (r.get("path") or "Unknown") if r["kind"] == "env_os" else "Unknown",
                "env_device": (r.get("path") or "Unknown") if r["kind"] == "env_device" else "Unknown",
                "beacons": r["views"],
                "g_browser": 0 if r["kind"] == "env_browser" else 1,
                "g_os": 0 if r["kind"] == "env_os" else 1,
                "g_device": 0 if r["kind"] == "env_device" else 1,
            }
            for r in events_rows
            if r.get("kind") in ("env_browser", "env_os", "env_device")
        ]
        if count_rows:
            counts = count_rows[0]
        else:
            counts = {"beacons": 0, "pageviews": 0, "interactions": 0, "errors": 0, "sampled": 0}
            for r in events_rows:
                kind = r.get("kind")
                if kind == "beacons":
                    counts["beacons"] = int(r.get("beacons") or 0)
                elif kind == "count_v":
                    counts["pageviews"] = int(r.get("pageviews") or 0)
                    counts["interactions"] = int(r.get("interactions") or 0)
                elif kind == "count_e":
                    counts["errors"] = int(r.get("errors") or 0)
        if rum_stride > 1 and not counts["beacons"]:
            return _rum_analytics_compute(
                service,
                start,
                end,
                filter_clauses,
                filter_params,
                prewhere_filters=prewhere_filters,
                where_filters=where_filters,
                errors_prewhere_filters=errors_prewhere_filters,
                errors_where_filters=errors_where_filters,
                allow_sampling=False,
                _known_sub_sampled=(
                    sub_sampled_by_kind["vitals"] > 0,
                    sub_sampled_by_kind["errors"] > 0,
                    sub_sampled_by_kind["ttlb"] > 0,
                ),
            )
    else:
        non_live_pre, non_live_final = _slowest_agg_clauses(unit_weight=False, with_edge=True)
        slowest_sql = (
            f"/* rum_analytics_slowest */ WITH ttlb_rows AS ("
            f"SELECT event_timestamp, req_id, resource_url, asn, metric_value, {ttlb_read.weight} AS w "
            f"FROM rum_vitals_facts PREWHERE {ttlb_prewhere}{ttlb_where_clause}), "
            f"{req_edge_cte}, "
            f"ttlb_joined AS ("
            f"SELECT resource_url, "
            f"if(startsWith(raw_asn, 'AS'), substring(raw_asn, 3), raw_asn) AS asn_key, "
            f"metric_value, w, edge_ms "
            f"FROM ("
            f"SELECT v.resource_url AS resource_url, "
            f"if(v.asn != '', v.asn, ifNull(r.req_asn, '')) AS raw_asn, "
            f"v.metric_value AS metric_value, v.w AS w, r.edge_ms AS edge_ms "
            f"FROM ttlb_rows AS v LEFT JOIN req_edge AS r ON v.req_id != '' AND r.rid = v.req_id)) "
            f"SELECT kind_k.1 AS kind, kind_k.2 AS k, {non_live_final} "
            f"{_slowest_from_preagg(non_live_pre)}"
        )
        environments_sql = (
            f"/* rum_analytics_environments */ SELECT if(browser = '', 'Unknown', browser) AS env_browser, "
            f"if(os = '', 'Unknown', os) AS env_os, if(device = '', 'Unknown', device) AS env_device, "
            f"{_weighted_beacons(identity=identity, weight=vitals_read.weight)} AS beacons, "
            f"grouping(browser) AS g_browser, grouping(os) AS g_os, "
            f"grouping(device) AS g_device FROM rum_vitals_facts PREWHERE {vitals_prewhere}"
            f"{vitals_where_clause} GROUP BY GROUPING SETS ((browser), (os), (device))"
        )
        events = (
            f"WITH events AS ("
            f"SELECT event_timestamp, {identity} AS beacon_id, 'vitals' AS src, metric_name, metric_value, pathname, "
            f"{_ROW_WEIGHT} AS w FROM rum_vitals_facts PREWHERE {vitals_prewhere}{vitals_where_clause} "
            f"UNION ALL "
            f"SELECT event_timestamp, {identity} AS beacon_id, 'errors' AS src, '' AS metric_name, "
            f"CAST(NULL AS Nullable(Float64)) AS metric_value, pathname, {_ROW_WEIGHT} AS w "
            f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_clause}) "
        )
        counts_sql = (
            events + f"/* rum_analytics_counts */ SELECT {_weighted_beacons()} AS beacons, "
            f"{_weighted_beacons(pageview)} AS pageviews, {_weighted_beacons(interaction)} AS interactions, "
            f"{_weighted_beacons(is_error)} AS errors, countIf(w > 1) > 0 AS sampled FROM events"
        )
        trends_sql = (
            events + f"/* rum_analytics_trends */ SELECT {bucket_sql} AS bucket, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'lcp') AS lcp, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'cls') AS cls, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'fcp') AS fcp, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'ttfb') AS ttfb, "
            f"{_weighted_beacons(is_vital)} AS views, {_weighted_beacons(pageview)} AS pageviews, "
            f"{_weighted_beacons(interaction)} AS interactions, {_weighted_beacons(is_error)} AS errors "
            "FROM events GROUP BY bucket ORDER BY bucket"
        )
        pages_sql = (
            events + "/* rum_analytics_pages */ SELECT pathname AS path, "
            f"{_weighted_beacons(is_vital)} AS views, {_weighted_beacons(is_error)} AS page_errors, "
            "avgOrNullIf(metric_value, metric_name = 'page_load') AS avg_load, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'lcp') AS lcp, "
            "quantileExactInclusiveOrNullIf(0.75)(metric_value, lower(metric_name) = 'cls') AS cls, "
            "page_errors * 100.0 / nullIf(views + page_errors, 0) AS error_rate "
            "FROM events GROUP BY pathname HAVING views > 0 ORDER BY error_rate DESC, avg_load DESC, path LIMIT 5"
        )
        queries = (
            counts_sql,
            vitals_sql,
            environments_sql,
            trends_sql,
            pages_sql,
            exceptions_sql,
            slowest_sql,
        )
        with ThreadPoolExecutor(max_workers=7) as pool:
            futs = [pool.submit(contextvars.copy_context().run, service.client.execute, q, params) for q in queries]
            count_rows, rows, environment_rows, trend_rows, page_rows, error_rows, slowest_rows = (
                f.result() for f in futs
            )
        counts = count_rows[0]
    no_data = False
    if not counts["beacons"]:
        any_vitals = " AND ".join(visible_fact_clauses("rum_vitals"))
        any_errors = " AND ".join(visible_fact_clauses("rum_errors"))
        any_data = service.client.execute(
            f"/* rum_analytics_any_data */ SELECT count() AS has_data FROM ("
            f"(SELECT event_id FROM rum_vitals_facts PREWHERE {any_vitals} LIMIT 1) UNION ALL "
            f"(SELECT event_id FROM rum_error_facts PREWHERE {any_errors} LIMIT 1))",
            {"service_id": service.service_id},
        )
        no_data = not any_data[0]["has_data"]

    browsers: dict[str, int] = {}
    operating_systems: dict[str, int] = {}
    devices: dict[str, int] = {}
    for row in environment_rows:
        if not row["g_browser"]:
            browsers[row["env_browser"]] = int(row["beacons"])
        elif not row["g_os"]:
            operating_systems[row["env_os"]] = int(row["beacons"])
        elif not row["g_device"]:
            devices[row["env_device"]] = int(row["beacons"])

    vitals: dict[str, Any] = {
        m: {"p75": None, "distribution": {"good": 0, "needs_improvement": 0, "poor": 0}}
        for m in ("lcp", "cls", "inp", "fcp", "ttfb")
    }
    vitals["fid"] = {"p75": None, "fcp": None, "ttfb": None}

    def seconds(value: float | None) -> float | None:
        if value is None:
            return None
        scaled = value / 1000.0 if value > 20 else value
        return round(scaled, 2)

    for r in rows:
        m, p75 = r["metric_name"].lower(), r["p75"]
        if m in ("lcp", "cls", "inp", "fcp", "ttfb"):
            if p75 is None:
                vitals[m]["p75"] = None
            elif m in ("lcp", "fcp", "ttfb"):
                vitals[m]["p75"] = seconds(p75)
            elif m == "cls":
                vitals[m]["p75"] = round(p75, 3)
            else:
                vitals[m]["p75"] = int(p75)
            if t := r["total"]:
                good = round(r["good"] * 100 / t, 2)
                poor = round(r["poor"] * 100 / t, 2)
                vitals[m]["distribution"] = {
                    "good": good,
                    "poor": poor,
                    "needs_improvement": round(max(0.0, 100.0 - good - poor), 2),
                }
        if m == "fid":
            vitals["fid"]["p75"] = round(p75, 1) if p75 is not None else None
        elif m in ("fcp", "ttfb"):
            vitals["fid"][m] = seconds(p75)

    trend_by_bucket = {}
    for row in trend_rows:
        ts = row["bucket"]
        dt = ts if isinstance(ts, datetime) else range_value(ts)
        norm_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        trend_by_bucket[norm_dt] = row

    trends: dict[str, list[Any]] = {
        k: [] for k in ("timestamps", "lcp", "cls", "fcp", "ttfb", "error_rate", "pageviews", "interactions", "errors")
    }
    curr = start.replace(minute=0, second=0, microsecond=0)
    end_incl = end - timedelta(microseconds=1) if end > start else end
    target = end_incl.replace(minute=0, second=0, microsecond=0)
    step = timedelta(hours=1) if hourly else timedelta(days=1)
    if not hourly:
        curr, target = curr.replace(hour=0), target.replace(hour=0)
    while not no_data and curr <= target:
        bucket_row = trend_by_bucket.get(curr)
        trends["timestamps"].append(curr.isoformat())
        trends["lcp"].append(seconds(bucket_row["lcp"]) if bucket_row else None)
        trends["cls"].append(round(bucket_row["cls"], 3) if bucket_row and bucket_row["cls"] is not None else None)
        trends["fcp"].append(seconds(bucket_row.get("fcp")) if bucket_row else None)
        trends["ttfb"].append(seconds(bucket_row.get("ttfb")) if bucket_row else None)
        denom = bucket_row["views"] + bucket_row["errors"] if bucket_row else 0
        trends["error_rate"].append(round(bucket_row["errors"] * 100.0 / denom, 2) if bucket_row and denom else None)
        for metric_key in ("pageviews", "interactions", "errors"):
            trends[metric_key].append(int(bucket_row[metric_key]) if bucket_row else 0)
        curr += step

    worst_pages = [
        {
            "path": _decode_pct(row["path"]),
            "views": row["views"],
            "avg_load_time": seconds(row["avg_load"]),
            "lcp_p75": seconds(row["lcp"]),
            "cls_p75": round(row["cls"], 3) if row["cls"] is not None else None,
            "error_rate": round(row["error_rate"], 2) if row["error_rate"] is not None else 0.0,
        }
        for row in page_rows
    ]
    slowest_urls = [
        {"url": _decode_pct(row["k"]), **_shape_rum_resource_latency_fields(row)}
        for row in slowest_rows
        if row.get("kind") == "url" and row.get("k")
    ]
    from backend.repositories.utils.response_shaping.asn import (
        format_asn_display_label,
        parse_asn_int,
        resolve_asn_names_map,
    )

    slowest_net_rows = [row for row in slowest_rows if row.get("kind") == "asn"]
    raw_asns = [row.get("k") for row in slowest_net_rows if row.get("k")]
    try:
        asn_names = resolve_asn_names_map(service.service_id, raw_asns) if raw_asns else {}
    except Exception:
        asn_names = {}
    slowest_networks = []
    for row in slowest_net_rows:
        raw_key = str(row.get("k") or "").strip()
        if not raw_key:
            continue
        asn_int = parse_asn_int(raw_key)
        asn_str = f"AS{asn_int}" if asn_int is not None else raw_key
        label = format_asn_display_label(asn_int, asn_names) if asn_int is not None else asn_str
        slowest_networks.append({"asn": asn_str, "label": label, **_shape_rum_resource_latency_fields(row)})
    estimated = bool(counts.get("sampled"))
    result = {
        "is_mock": False,
        "no_data": no_data,
        # True when any beacon in the window came from a sampled session: counts are estimates.
        "estimated": estimated,
        **(
            {
                "_approx": True,
                "_approx_note": "Counts are inverse-probability estimates from sampled RUM sessions.",
            }
            if estimated
            else {}
        ),
        "beacon_count": int(counts["beacons"]),
        "pageview_count": int(counts["pageviews"]),
        "interaction_count": int(counts["interactions"]),
        "error_count": int(counts["errors"]),
        "vitals": vitals,
        "worst_pages": worst_pages,
        "slowest_urls": slowest_urls,
        "slowest_networks": slowest_networks,
        "errors": [
            {
                "message": _decode_pct(row["error_message"]),
                "file": _decode_pct(row["error_file"] or "unknown.js") or "unknown.js",
                "line": int(row.get("error_line") or 0),
                "col": int(row.get("error_col") or 0),
                "count": row["count"],
            }
            for row in error_rows
        ],
        "trends": trends,
        "environments": {"browsers": browsers, "os": operating_systems, "devices": devices},
    }
    if no_data:
        result["message"] = "Waiting for real-time RUM user events..."
        for metric in ("lcp", "cls", "inp"):
            vitals[metric]["distribution"] = None
    return result


def rum_beacons_by_date(
    service: HighScaleService, start_time: str | None, end_time: str | None
) -> dict[str, tuple[int, int]]:
    """``{UTC date: (beacon requests, log objects)}`` across vitals and errors in the inclusive window.

    A beacon request is one RUM log line (not a page view, which sends several). Each log object was one
    Class A PUT, so an object spanning midnight counts on its first day only.
    """
    start, end = parse_time_window(start_time, end_time, utc=True, now=datetime.now(UTC))
    if end < start:
        raise ValueError("RUM end time precedes start time")
    window = ["event_timestamp >= {start:DateTime64(3, 'UTC')}", "event_timestamp <= {end:DateTime64(3, 'UTC')}"]
    prewhere_vitals = " AND ".join([*visible_fact_clauses("rum_vitals"), *window])
    prewhere_errors = " AND ".join([*visible_fact_clauses("rum_errors"), *window])
    rows = service.client.execute(
        "WITH events AS (SELECT event_timestamp, source_object_key, line_ordinal FROM rum_vitals_facts "
        f"PREWHERE {prewhere_vitals} UNION ALL SELECT event_timestamp, source_object_key, line_ordinal "
        f"FROM rum_error_facts PREWHERE {prewhere_errors}) "
        "/* rum_beacons_by_date */ SELECT toString(day) AS date, sum(lines) AS beacons, "
        "countIf(day = first_day) AS log_objects FROM ("
        "SELECT day, lines, min(day) OVER (PARTITION BY source_object_key) AS first_day FROM ("
        "SELECT toDate(event_timestamp, 'UTC') AS day, source_object_key, uniqExact(line_ordinal) AS lines "
        "FROM events GROUP BY day, source_object_key)) "
        "GROUP BY day ORDER BY day",
        {"service_id": service.service_id, "start": start, "end": end},
    )
    return {str(row["date"]): (int(row["beacons"]), int(row["log_objects"])) for row in rows}


def _parse_ttfb_ms(value: Any, *, min_value: float = 0.0, scale_lt: float = 1.0, truncate: bool = False) -> int | None:
    """Convert TTFB in seconds or milliseconds to whole ms (`None` below ``min_value`` or <= 0)."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number <= 0 or number < min_value:
        return None
    ms = number * 1000 if number < scale_lt else number
    whole = int(ms) if truncate else round(ms)
    return whole if whole > 0 else None


def _ttfb_ms(value: Any) -> int | None:
    return _parse_ttfb_ms(value, min_value=0.0, scale_lt=1.0)


def _edge_ttfb_ms(value: Any) -> int | None:
    """Convert edge beacon TTFB to whole ms, ignoring sub-5ms synthetic 204 beacon responses."""
    return _parse_ttfb_ms(value, min_value=0.005, scale_lt=15.0, truncate=True)


def _is_ttfb_vital(name: Any) -> bool:
    return str(name or "").upper() in ("TTFB", "TIME_TO_FIRST_BYTE")


def _usable_req_id(raw_req_id: Any) -> str:
    val = str(raw_req_id or "").strip()
    return "" if _needs_nav_rid_backfill(val) else val


def _pick_closest_ttfb(ts: Any, candidates: list[tuple[Any, int]] | None) -> int | None:
    if not candidates:
        return None
    best_ms: int | None = None
    best_diff = float("inf")
    for cand_ts, ms in candidates:
        diff = _ts_diff_seconds(cand_ts, ts)
        if diff < best_diff:
            best_diff = diff
            best_ms = ms
    return best_ms if best_ms is not None else candidates[0][1]


_HEX_REQ_ID_RE = _re.compile(r"^[0-9a-fA-F]{24,}$")


def _needs_nav_rid_backfill(raw_req_id: Any) -> bool:
    val = str(raw_req_id or "").strip()
    return not val or bool(_HEX_REQ_ID_RE.fullmatch(val))


def _ts_diff_seconds(a: Any, b: Any) -> float:
    if isinstance(a, datetime) and isinstance(b, datetime):
        da = a if a.tzinfo is not None else a.replace(tzinfo=UTC)
        db = b if b.tzinfo is not None else b.replace(tzinfo=UTC)
        return abs((da - db).total_seconds())
    return float("inf")


def _match_nav_req_id(row: Mapping[str, Any], nav_candidates: list[dict[str, Any]]) -> str | None:
    path = _decode_pct(row.get("pathname") or "/") or "/"
    cid = str(row.get("cid") or "")
    ts = row.get("timestamp")
    best_rid: str | None = None
    best_diff = float("inf")
    for nav in nav_candidates:
        if nav["path"] != path:
            continue
        if cid and nav["cid"] and cid != nav["cid"]:
            continue
        diff = _ts_diff_seconds(nav["ts"], ts)
        if not cid and diff > 0:
            continue
        if diff < best_diff:
            best_diff = diff
            best_rid = nav["req_id"]
    return best_rid


def rum_live_events(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    limit: int,
    filters: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    start_dt, end_dt = parse_time_window(start_time, end_time, now=datetime.now(UTC))
    vitals_pre, vitals_where, vitals_params = _filter_clauses_split(filters, dataset="vitals")
    errors_pre, errors_where, errors_params = _filter_clauses_split(filters, dataset="errors")
    vitals_clauses = [*vitals_pre, *vitals_where]
    errors_clauses = [*errors_pre, *errors_where]
    filter_params = {**vitals_params, **errors_params}
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if _HS_RUM_CACHE_TTL > 0 and is_real_ch and start_time is not None and end_time is not None:
        digest = digest_cache_key(
            {
                "ep": "hs_rum_live_events",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(start_time),
                "e": normalize_cache_bound(end_time),
                "l": int(limit),
                "f": sorted((str(k), v) for k, v in (filters or {}).items()),
            },
            {"name": service.service_id, "service_id": service.service_id},
        )
        memo_key = f"{service.service_id}:{digest}"

    def _compute() -> dict[str, Any]:
        events = _rum_live_events_compute(
            service,
            start_dt,
            end_dt,
            limit,
            vitals_clauses,
            filter_params,
            errors_filter_clauses=errors_clauses,
            prewhere_filters=vitals_pre,
            where_filters=vitals_where,
            errors_prewhere_filters=errors_pre,
            errors_where_filters=errors_where,
        )
        return {"events": events}

    if memo_key is not None:
        return list(_rum_memo.get_or_build(memo_key, "hs_rum_live", _compute).get("events", []))
    return _compute()["events"]


def _rum_live_events_compute(
    service: HighScaleService,
    start_dt: datetime,
    end_dt: datetime,
    limit: int,
    filter_clauses: list[str],
    filter_params: dict[str, Any],
    *,
    errors_filter_clauses: list[str] | None = None,
    prewhere_filters: list[str] | None = None,
    where_filters: list[str] | None = None,
    errors_prewhere_filters: list[str] | None = None,
    errors_where_filters: list[str] | None = None,
) -> list[dict[str, Any]]:
    window = ["event_timestamp >= {start_time:DateTime64(3)}", "event_timestamp < {end_time:DateTime64(3)}"]
    v_pre = list(prewhere_filters) if prewhere_filters is not None else []
    v_rem = list(where_filters) if where_filters is not None else list(filter_clauses)
    e_pre = list(errors_prewhere_filters) if errors_prewhere_filters is not None else v_pre
    e_rem = (
        list(errors_where_filters)
        if errors_where_filters is not None
        else (list(errors_filter_clauses) if errors_filter_clauses is not None else v_rem)
    )
    vitals_prewhere = " AND ".join([*visible_fact_clauses("rum_vitals"), *window, *v_pre])
    errors_prewhere = " AND ".join([*visible_fact_clauses("rum_errors"), *window, *e_pre])
    vitals_where_sql = f" WHERE {' AND '.join(v_rem)}" if v_rem else ""
    errors_where_sql = f" WHERE {' AND '.join(e_rem)}" if e_rem else ""

    query = (
        f"/* rum_live_events */ SELECT * FROM ("
        f"SELECT * FROM (SELECT event_timestamp AS timestamp, "
        f"if(metric_name = 'ttlb', 'resource', 'pageview') AS type, "
        f"if(metric_name = 'ttlb' AND resource_url != '', resource_url, pathname) AS pathname, "
        f"metric_name, metric_value, metric_rating, browser, os, device, client_id AS cid, "
        f"coalesce(nullIf(req_id, ''), coalesce(toString(request_event_id), '')) AS req_id, "
        f"resource_url, "
        f"'' AS error_message, city, region, country, pop, tls, ttfb FROM rum_vitals_facts "
        f"PREWHERE {vitals_prewhere}{vitals_where_sql} "
        f"ORDER BY event_timestamp DESC LIMIT {{limit:UInt32}}) UNION ALL "
        f"SELECT * FROM (SELECT event_timestamp AS timestamp, 'error' AS type, pathname, '' AS metric_name, "
        f"CAST(NULL AS Nullable(Float64)) AS metric_value, '' AS metric_rating, browser, os, device, "
        f"client_id AS cid, coalesce(nullIf(req_id, ''), coalesce(toString(request_event_id), '')) AS req_id, "
        f"'' AS resource_url, "
        f"error_message, city, region, country, pop, tls, ttfb "
        f"FROM rum_error_facts PREWHERE {errors_prewhere}{errors_where_sql} ORDER BY event_timestamp DESC LIMIT {{limit:UInt32}})"
        f")\n    ORDER BY timestamp DESC LIMIT {{limit:UInt32}}"
    )
    live_ch = _is_live_clickhouse_client(service.client)
    base_params = {"service_id": service.service_id, "end_time": end_dt, "limit": limit, **filter_params}
    if live_ch and (end_dt - start_dt) > timedelta(hours=1):
        narrow_start = end_dt - timedelta(hours=1)
        res = service.client.execute(query, {**base_params, "start_time": narrow_start})
        if len(res) < limit:
            res = service.client.execute(query, {**base_params, "start_time": start_dt})
    else:
        res = service.client.execute(query, {**base_params, "start_time": start_dt})

    from backend.utils.pop_utils import clean_edge_meta_str, resolve_pop_geo_fallback

    nav_candidates: list[dict[str, Any]] = []
    for d in res:
        if d.get("type") == "resource":
            cand_rid = str(d.get("req_id") or "").strip()
            res_url = _decode_pct(d.get("resource_url") or "")
            path = _decode_pct(d.get("pathname") or "/") or "/"
            if cand_rid and res_url and res_url == path:
                nav_candidates.append(
                    {"ts": d.get("timestamp"), "cid": str(d.get("cid") or ""), "path": path, "req_id": cand_rid}
                )
    unresolved: list[dict[str, Any]] = []
    for d in res:
        if d.get("type", "pageview") != "resource" and _needs_nav_rid_backfill(d.get("req_id")):
            matched = _match_nav_req_id(d, nav_candidates)
            if matched:
                d["req_id"] = matched
            else:
                unresolved.append(d)

    def _collect_ttfb_index() -> tuple[
        dict[str, int], dict[str, list[tuple[Any, int]]], dict[str, int], dict[str, list[tuple[Any, int]]]
    ]:
        r_vital: dict[str, int] = {}
        c_vital: dict[str, list[tuple[Any, int]]] = {}
        r_edge: dict[str, int] = {}
        c_edge: dict[str, list[tuple[Any, int]]] = {}
        for d in res:
            rid = _usable_req_id(d.get("req_id"))
            cid_str = str(d.get("cid") or "")
            ts = d.get("timestamp")
            if _is_ttfb_vital(d.get("metric_name")) and d.get("metric_value") is not None:
                ms = _ttfb_ms(d.get("metric_value"))
                if ms is not None:
                    if rid and rid not in r_vital:
                        r_vital[rid] = ms
                    if cid_str:
                        c_vital.setdefault(cid_str, []).append((ts, ms))
            edge_ms = _edge_ttfb_ms(d.get("ttfb"))
            if edge_ms is not None:
                if rid and rid not in r_edge:
                    r_edge[rid] = edge_ms
                if cid_str:
                    c_edge.setdefault(cid_str, []).append((ts, edge_ms))
        return r_vital, c_vital, r_edge, c_edge

    req_vital_ttfb, cid_vital_candidates, req_edge_ttfb, cid_edge_candidates = _collect_ttfb_index()

    def _collect_needed_ttfb(rows_to_check: list[dict[str, Any]]) -> tuple[list[str], list[str], list[datetime]]:
        n_rids: list[str] = []
        n_cids: list[str] = []
        t_stamps: list[datetime] = []
        for d in rows_to_check:
            ts = d.get("timestamp")
            if not isinstance(ts, datetime):
                continue
            if _is_ttfb_vital(d.get("metric_name")) and _ttfb_ms(d.get("metric_value")) is not None:
                continue
            rid = _usable_req_id(d.get("req_id"))
            cid_str = str(d.get("cid") or "")
            has_in_batch_ttfb = (
                (bool(rid) and (rid in req_vital_ttfb or rid in req_edge_ttfb))
                or (not rid and bool(cid_str) and (cid_str in cid_vital_candidates or cid_str in cid_edge_candidates))
                or _edge_ttfb_ms(d.get("ttfb")) is not None
            )
            if has_in_batch_ttfb:
                continue
            if rid:
                if rid not in n_rids:
                    n_rids.append(rid)
                t_stamps.append(ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC))
            elif cid_str:
                if cid_str not in n_cids:
                    n_cids.append(cid_str)
                t_stamps.append(ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC))
        return n_rids, n_cids, t_stamps

    def _run_nav_rid(nav_timestamps: list[datetime]) -> list[dict[str, Any]]:
        min_ts, max_ts = min(nav_timestamps), max(nav_timestamps)
        return service.client.execute(
            f"/* rum_live_events_nav_rid */ SELECT event_timestamp AS timestamp, client_id AS cid, "
            f"pathname, req_id FROM rum_vitals_facts PREWHERE {' AND '.join(visible_fact_clauses('rum_vitals'))} "
            f"AND event_timestamp >= {{nav_start:DateTime64(3, 'UTC')}} "
            f"AND event_timestamp <= {{nav_end:DateTime64(3, 'UTC')}} "
            f"AND metric_name = 'ttlb' AND req_id != '' AND resource_url = pathname "
            f"ORDER BY event_timestamp DESC LIMIT 500",
            {
                "service_id": service.service_id,
                "nav_start": min_ts - timedelta(minutes=5),
                "nav_end": max_ts + timedelta(minutes=1),
            },
        )

    def _run_ttfb_backfill(n_rids: list[str], n_cids: list[str], t_stamps: list[datetime]) -> list[dict[str, Any]]:
        min_ts, max_ts = min(t_stamps), max(t_stamps)
        match_clauses: list[str] = []
        backfill_params: dict[str, Any] = {
            "service_id": service.service_id,
            "ttfb_start": min_ts - timedelta(minutes=5),
            "ttfb_end": max_ts + timedelta(minutes=1),
        }
        if n_rids:
            match_clauses.append("req_id IN JSONExtract({needed_rids:String}, 'Array(String)')")
            backfill_params["needed_rids"] = json.dumps(n_rids)
        if n_cids:
            match_clauses.append("client_id IN JSONExtract({needed_cids:String}, 'Array(String)')")
            backfill_params["needed_cids"] = json.dumps(n_cids)
        return service.client.execute(
            f"/* rum_live_ttfb_backfill */ SELECT event_timestamp AS timestamp, client_id AS cid, "
            f"coalesce(nullIf(req_id, ''), coalesce(toString(request_event_id), '')) AS req_id, metric_value "
            f"FROM rum_vitals_facts PREWHERE {' AND '.join(visible_fact_clauses('rum_vitals'))} "
            f"AND event_timestamp >= {{ttfb_start:DateTime64(3, 'UTC')}} "
            f"AND event_timestamp <= {{ttfb_end:DateTime64(3, 'UTC')}} "
            f"AND lower(metric_name) IN ('ttfb', 'time_to_first_byte') AND metric_value > 0 "
            f"AND ({' OR '.join(match_clauses)}) "
            f"ORDER BY event_timestamp DESC LIMIT 500",
            backfill_params,
        )

    def _ingest_ttfb_rows(fetched_ttfb: list[dict[str, Any]]) -> None:
        for row in fetched_ttfb:
            ms = _ttfb_ms(row.get("metric_value"))
            if ms is None:
                continue
            rid = _usable_req_id(row.get("req_id"))
            cid_str = str(row.get("cid") or "")
            if rid and rid not in req_vital_ttfb:
                req_vital_ttfb[rid] = ms
            if cid_str:
                cid_vital_candidates.setdefault(cid_str, []).append((row.get("timestamp"), ms))

    unresolved_timestamps = [
        ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC)
        for d in unresolved
        if isinstance((ts := d.get("timestamp")), datetime)
    ]
    unresolved_ids = {id(d) for d in unresolved}
    resolved_subset = [d for d in res if id(d) not in unresolved_ids]
    pre_rids, pre_cids, pre_ts = _collect_needed_ttfb(resolved_subset)

    if unresolved and unresolved_timestamps and pre_ts and (pre_rids or pre_cids):
        # Include cids from unresolved rows in the parallel TTFB fetch so we only
        # need a second TTFB query if nav_rid newly resolves a req_id that still lacks TTFB.
        parallel_rids, parallel_cids, parallel_ts = _collect_needed_ttfb(res)
        with ThreadPoolExecutor(max_workers=2) as pool:
            nav_fut = pool.submit(contextvars.copy_context().run, _run_nav_rid, unresolved_timestamps)
            ttfb_fut = pool.submit(
                contextvars.copy_context().run, _run_ttfb_backfill, parallel_rids, parallel_cids, parallel_ts
            )
            fetched_nav = nav_fut.result()
            _ingest_ttfb_rows(ttfb_fut.result())
        extra_candidates = [
            {
                "ts": nav.get("timestamp"),
                "cid": str(nav.get("cid") or ""),
                "path": _decode_pct(nav.get("pathname") or "/") or "/",
                "req_id": str(nav.get("req_id") or "").strip(),
            }
            for nav in fetched_nav
            if str(nav.get("req_id") or "").strip()
        ]
        newly_resolved: list[dict[str, Any]] = []
        if extra_candidates:
            for d in unresolved:
                matched = _match_nav_req_id(d, extra_candidates)
                if matched:
                    d["req_id"] = matched
                    newly_resolved.append(d)
        if newly_resolved:
            post_rids, post_cids, post_ts = _collect_needed_ttfb(newly_resolved)
            if post_ts and (post_rids or post_cids):
                _ingest_ttfb_rows(_run_ttfb_backfill(post_rids, post_cids, post_ts))
    else:
        if unresolved and unresolved_timestamps:
            fetched_nav = _run_nav_rid(unresolved_timestamps)
            extra_candidates = [
                {
                    "ts": nav.get("timestamp"),
                    "cid": str(nav.get("cid") or ""),
                    "path": _decode_pct(nav.get("pathname") or "/") or "/",
                    "req_id": str(nav.get("req_id") or "").strip(),
                }
                for nav in fetched_nav
                if str(nav.get("req_id") or "").strip()
            ]
            if extra_candidates:
                for d in unresolved:
                    matched = _match_nav_req_id(d, extra_candidates)
                    if matched:
                        d["req_id"] = matched
        needed_rids, needed_cids, ttfb_timestamps = _collect_needed_ttfb(res)
        if ttfb_timestamps and (needed_rids or needed_cids):
            _ingest_ttfb_rows(_run_ttfb_backfill(needed_rids, needed_cids, ttfb_timestamps))

    events: list[dict[str, Any]] = []
    for d in res:
        etype = d.get("type", "pageview")
        mname, mrating, mval = d.get("metric_name"), d.get("metric_rating"), d.get("metric_value")
        path = _decode_pct(d.get("pathname") or "/") or "/"
        browser = clean_edge_meta_str(d.get("browser")) or "Unknown"
        os_name = clean_edge_meta_str(d.get("os")) or "Unknown"
        device_name = clean_edge_meta_str(d.get("device")) or "Unknown"
        city_c, region_c, country_c = resolve_pop_geo_fallback(
            d.get("pop"), d.get("city"), d.get("region"), d.get("country")
        )
        pop_c = clean_edge_meta_str(d.get("pop"))
        tls_c = clean_edge_meta_str(d.get("tls"))
        ts = d.get("timestamp")
        req_id = str(d.get("req_id") or "")
        usable_rid = _usable_req_id(req_id)
        cid_str = str(d.get("cid") or "")
        ttfb_ms = (
            (_ttfb_ms(mval) if (_is_ttfb_vital(mname) and mval is not None) else None)
            or (req_vital_ttfb.get(usable_rid) if usable_rid else None)
            or _pick_closest_ttfb(ts, cid_vital_candidates.get(cid_str))
            or _edge_ttfb_ms(d.get("ttfb"))
            or (req_edge_ttfb.get(usable_rid) if usable_rid else None)
            or _pick_closest_ttfb(ts, cid_edge_candidates.get(cid_str))
        )
        res_url = _decode_pct(d.get("resource_url") or "")
        meta = {
            "browser": {"name": browser},
            "os": {"name": os_name},
            "device": {"type": device_name},
            "page": {"url": path},
        }
        context = {
            "cid": d.get("cid"),
            "req_id": req_id,
            "resource_url": res_url,
            "city": city_c or "Unknown",
            "region": region_c or "Unknown",
            "country": country_c or "Unknown",
            "pop": pop_c or "Unknown",
            "tls": tls_c or "Unknown",
            "ttfb": ttfb_ms,
        }
        if etype == "error":
            desc = _decode_pct(d.get("error_message") or "JS Error") or "JS Error"
            raw_log: dict[str, Any] = {
                "meta": meta,
                "measurements": [],
                "exceptions": [{"type": "Error", "value": desc}],
                **context,
            }
        elif etype == "resource":
            ms_label = f"{round(float(mval))}ms" if mval is not None else "—"
            desc = f"Resource TTLB: {ms_label}"
            raw_log = {
                "meta": meta,
                "measurements": [{"type": "resource-timing", "values": {"ttlb": mval}, "url": res_url or path}],
                "exceptions": [],
                **context,
            }
        else:
            desc = "Page loaded successfully"
            if mname:
                desc = f"Metric {mname.upper()}: {float(mval)}" if mval is not None else f"Metric {mname.upper()}"
                if mrating:
                    desc += f" ({mrating.upper()})"
            if mname:
                measurements = [{"type": "web-vitals", "values": {mname: mval}, "context": {"rating": mrating or ""}}]
            else:
                measurements = []
            raw_log = {"meta": meta, "measurements": measurements, "exceptions": [], **context}
        events.append(
            {
                "time": _iso(d.get("timestamp")),
                "type": etype,
                "path": path,
                "desc": desc,
                "browser": browser,
                "os": os_name,
                "req_id": req_id or None,
                "resource_url": res_url or None,
                "metric_name": mname or None,
                "metric_value": float(mval) if mval is not None else None,
                "raw_log": raw_log,
            }
        )
    return events


def rum_request_log(
    service: HighScaleService,
    req_id: str,
    timestamp: str | None = None,
    *,
    start_time: str | None = None,
    end_time: str | None = None,
) -> dict[str, Any]:
    """Look up the matching edge request log row by ``_cf_rid`` for a RUM event."""
    clean_rid = req_id.strip()
    if not clean_rid or len(clean_rid) > 128 or any(ch.isspace() or ord(ch) < 32 for ch in clean_rid):
        raise ValueError("Invalid request ID")

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    req_ts_sql = request_timestamp_sql(table)
    params: dict[str, Any] = {"service_id": service.service_id, "req_id": clean_rid}
    clauses = [*visible_fact_clauses("request", table=table), "_cf_rid = {req_id:String}"]
    if start_time is not None or end_time is not None:
        start_dt, end_dt = parse_time_window(
            start_time, end_time, default=timedelta(days=7), utc=True, now=datetime.now(UTC)
        )
        params["start"] = start_dt
        params["end"] = end_dt
    elif timestamp:
        start_dt, end_dt = parse_time_window(timestamp, timestamp, utc=True, now=datetime.now(UTC))
        params["start"] = start_dt - timedelta(hours=2)
        params["end"] = end_dt + timedelta(hours=2)
    else:
        now = datetime.now(UTC)
        params["start"] = now - timedelta(days=7)
        params["end"] = now + timedelta(hours=1)
    params["scan_start"] = params["start"].replace(microsecond=0)
    clauses.append("event_timestamp >= {scan_start:DateTime64(3, 'UTC')}")
    clauses.append("event_timestamp < {end:DateTime64(3, 'UTC')}")
    if params["start"].microsecond:
        clauses.append(f"{req_ts_sql} >= {{start:DateTime64(3, 'UTC')}}")
    if params["end"].microsecond:
        clauses.append(f"{req_ts_sql} < {{end:DateTime64(3, 'UTC')}}")

    asn_expr = "ifNull(toString(`_cf_asn`), '')" if is_v2 else "_cf_asn"
    resp_bytes_expr = "toInt64(`_cf_resp_bytes`)" if is_v2 else "toInt64OrNull(nullIf(_cf_resp_bytes, ''))"
    client_ip_expr = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS client_ip" if is_v2 else "client_ip"
    sql = (
        "/* rum_request_log */ SELECT "
        f"{req_ts_sql} AS timestamp, _cf_rid AS rid, _cf_method AS method, url, _cf_host AS host, "
        f"{_req_status_expr(is_v2)} AS status, _cf_cache AS cache, _cf_pop AS pop, "
        f"country, _cf_city AS city, _cf_region AS region, {asn_expr} AS asn, "
        f"{_req_elapsed_expr(is_v2)} / 1000.0 AS elapsed_ms, "
        f"{_req_ttfb_expr(is_v2)} * 1000.0 AS ttfb_ms, "
        f"{resp_bytes_expr} AS resp_bytes, "
        f"{client_ip_expr}, _cf_ua AS ua, _cf_proto AS proto, _cf_tls AS tls "
        f"FROM {table} WHERE {' AND '.join(clauses)} "
        "ORDER BY timestamp DESC LIMIT 1"
    )
    rows = service.client.execute(sql, params)
    if not rows:
        return {"found": False, "req_id": clean_rid, "request": None}
    row = dict(rows[0])
    row["timestamp"] = _iso(row.get("timestamp"))
    if row.get("elapsed_ms") is not None:
        row["elapsed_ms"] = round(float(row["elapsed_ms"]), 2)
    if row.get("ttfb_ms") is not None:
        row["ttfb_ms"] = round(float(row["ttfb_ms"]), 2)
    return {"found": True, "req_id": clean_rid, "request": row}


def _safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        num = float(val)
        return num if num == num else None
    except (TypeError, ValueError):
        return None


def hs_rum_waterfall(
    service: HighScaleService,
    rid: str | None = None,
    trace_id: str | None = None,
    edge_sid: str | None = None,
    url: str | None = None,
    timestamp: str | None = None,
    *,
    start_time: str | None = None,
    end_time: str | None = None,
) -> dict[str, Any]:
    """Fetch interleaved span timeline and related data for a RUM waterfall."""
    if not (rid or trace_id or edge_sid or (url and timestamp)):
        raise ValueError("Must provide rid, trace_id, edge_sid, or url+timestamp")

    params: dict[str, Any] = {"service_id": service.service_id}
    if start_time is not None or end_time is not None:
        start_dt, end_dt = parse_time_window(
            start_time, end_time, default=timedelta(hours=24), utc=True, now=datetime.now(UTC)
        )
        params["start"] = start_dt
        params["end"] = end_dt
    elif timestamp:
        start_dt, end_dt = parse_time_window(timestamp, timestamp, utc=True, now=datetime.now(UTC))
        params["start"] = start_dt - timedelta(minutes=5)
        params["end"] = end_dt + timedelta(minutes=5)
    else:
        now = datetime.now(UTC)
        params["start"] = now - timedelta(hours=24)
        params["end"] = now + timedelta(minutes=5)

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    req_ts_sql = request_timestamp_sql(table)
    params["scan_start"] = params["start"].replace(microsecond=0)
    req_filters: list[str] = [
        *visible_fact_clauses("request", table=table),
        "event_timestamp >= {scan_start:DateTime64(3, 'UTC')}",
        "event_timestamp < {end:DateTime64(3, 'UTC')}",
    ]
    if params["start"].microsecond:
        req_filters.append(f"{req_ts_sql} >= {{start:DateTime64(3, 'UTC')}}")
    if params["end"].microsecond:
        req_filters.append(f"{req_ts_sql} < {{end:DateTime64(3, 'UTC')}}")
    rum_v_filters: list[str] = [
        *visible_fact_clauses("rum_vitals"),
        "event_timestamp >= {start:DateTime64(3, 'UTC')}",
        "event_timestamp < {end:DateTime64(3, 'UTC')}",
    ]
    rum_e_filters: list[str] = [
        *visible_fact_clauses("rum_errors"),
        "event_timestamp >= {start:DateTime64(3, 'UTC')}",
        "event_timestamp < {end:DateTime64(3, 'UTC')}",
    ]

    if rid:
        params["rid"] = rid.strip()
        req_filters.append("_cf_rid = {rid:String}")
        rum_v_filters.append("req_id = {rid:String}")
        rum_e_filters.append("req_id = {rid:String}")
    if trace_id:
        params["trace_id"] = trace_id.strip()
        req_filters.append("_cf_trace_id = {trace_id:String}")
        rum_v_filters.append("trace_id = {trace_id:String}")
        rum_e_filters.append("trace_id = {trace_id:String}")
    if edge_sid:
        params["edge_sid"] = edge_sid.strip()
        req_filters.append("_cf_edge_sid = {edge_sid:String}")
        rum_v_filters.append("edge_sid = {edge_sid:String}")
        rum_e_filters.append("edge_sid = {edge_sid:String}")
    if url and not (rid or trace_id or edge_sid):
        params["url_val"] = url
        req_filters.append("url = {url_val:String}")
        rum_v_filters.append("pathname = {url_val:String}")
        rum_e_filters.append("pathname = {url_val:String}")

    ottfb_expr = "toFloat64(`_cf_ottfb`)" if is_v2 else "toFloat64OrNull(nullIf(custom_fields['ottfb'], ''))"
    ottlb_expr = "toFloat64(`_cf_ottlb`)" if is_v2 else "toFloat64OrNull(nullIf(custom_fields['ottlb'], ''))"
    client_ip_expr = f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS client_ip" if is_v2 else "client_ip"
    req_sql = (
        "/* rum_waterfall_req */ SELECT "
        f"{req_ts_sql} AS timestamp, _cf_rid AS rid, _cf_trace_id AS trace_id, "
        "_cf_edge_sid AS edge_sid, _cf_method AS method, url, _cf_host AS host, "
        f"{_req_status_expr(is_v2)} AS status, _cf_cache AS cache, _cf_pop AS pop, "
        f"{_req_elapsed_expr(is_v2)} / 1000.0 AS elapsed_ms, "
        f"{_req_ttfb_expr(is_v2)} * 1000.0 AS ttfb_ms, "
        f"{ottfb_expr} / 1000.0 AS origin_ttfb_ms, "
        f"{ottlb_expr} / 1000.0 AS origin_ttlb_ms, "
        f"{client_ip_expr}, cmcd['bl'] AS cmcd_bl, cmcd['br'] AS cmcd_br, "
        "cmcd['ot'] AS cmcd_ot, cmcd['sf'] AS cmcd_sf "
        f"FROM {table} PREWHERE {' AND '.join(req_filters)} "
        "ORDER BY timestamp ASC LIMIT 10"
    )
    vitals_sql = (
        "/* rum_waterfall_vitals */ SELECT event_timestamp AS timestamp, req_id, trace_id, edge_sid, "
        "pathname, metric_name, metric_value, metric_rating, ttfb "
        f"FROM rum_vitals_facts PREWHERE {' AND '.join(rum_v_filters)} "
        "ORDER BY event_timestamp ASC LIMIT 100"
    )
    errors_sql = (
        "/* rum_waterfall_errors */ SELECT event_timestamp AS timestamp, req_id, trace_id, edge_sid, "
        "pathname, error_message, error_file, error_line, error_col "
        f"FROM rum_error_facts PREWHERE {' AND '.join(rum_e_filters)} "
        "ORDER BY event_timestamp ASC LIMIT 50"
    )

    with ThreadPoolExecutor(max_workers=3) as pool:
        req_fut = pool.submit(contextvars.copy_context().run, service.client.execute, req_sql, params)
        vital_fut = pool.submit(contextvars.copy_context().run, service.client.execute, vitals_sql, params)
        error_fut = pool.submit(contextvars.copy_context().run, service.client.execute, errors_sql, params)
        req_rows = req_fut.result() or []
        vital_rows = vital_fut.result() or []
        error_rows = error_fut.result() or []

    if not req_rows and not vital_rows and not error_rows:
        return {"found": False, "waterfall": None}

    first_req = dict(req_rows[0]) if req_rows else {}
    spans: list[dict[str, Any]] = []
    for row in req_rows:
        elapsed_ms = _safe_float(row.get("elapsed_ms")) or 0.0
        ttfb_ms = _safe_float(row.get("ttfb_ms"))
        origin_ttlb_ms = _safe_float(row.get("origin_ttlb_ms"))
        pop = str(row.get("pop") or "edge")
        cache = str(row.get("cache") or "")
        spans.append(
            {
                "name": f"Edge {row.get('method') or 'GET'} ({pop}) [{cache or 'UNKNOWN'}]",
                "category": "edge",
                "start_ms": 0.0,
                "duration_ms": round(elapsed_ms, 2),
                "status": row.get("status"),
                "url": row.get("url"),
                "client_ip": row.get("client_ip"),
            }
        )
        if ttfb_ms is not None and ttfb_ms > 0:
            spans.append(
                {
                    "name": "Edge TTFB",
                    "category": "ttfb",
                    "start_ms": 0.0,
                    "duration_ms": round(ttfb_ms, 2),
                }
            )
        if origin_ttlb_ms is not None and origin_ttlb_ms > 0:
            spans.append(
                {
                    "name": "Origin Fetch",
                    "category": "origin",
                    "start_ms": round(ttfb_ms or 0.0, 2),
                    "duration_ms": round(origin_ttlb_ms, 2),
                }
            )

    vitals: dict[str, Any] = {}
    for v in vital_rows:
        mname = str(v.get("metric_name") or "").strip()
        mval = _safe_float(v.get("metric_value"))
        if not mname or mval is None:
            continue
        vitals[mname.lower()] = {
            "value": round(mval, 2),
            "rating": v.get("metric_rating"),
            "timestamp": _iso(v.get("timestamp")),
        }
        if mname.lower() in ("page_load", "ttfb", "fcp", "lcp", "inp"):
            spans.append(
                {
                    "name": f"RUM {mname.upper()}",
                    "category": "rum",
                    "start_ms": 0.0,
                    "duration_ms": round(mval, 2),
                }
            )

    errors = [
        {
            "timestamp": _iso(e.get("timestamp")),
            "message": str(e.get("error_message") or ""),
            "file": str(e.get("error_file") or ""),
            "line": e.get("error_line"),
            "col": e.get("error_col"),
        }
        for e in error_rows
    ]

    cmcd = {
        k.removeprefix("cmcd_"): first_req[k]
        for k in ("cmcd_bl", "cmcd_br", "cmcd_ot", "cmcd_sf")
        if first_req.get(k) not in (None, "")
    }

    resolved_rid = rid or first_req.get("rid") or (vital_rows[0].get("req_id") if vital_rows else None)
    resolved_trace = trace_id or first_req.get("trace_id") or (vital_rows[0].get("trace_id") if vital_rows else None)
    resolved_sid = edge_sid or first_req.get("edge_sid") or (vital_rows[0].get("edge_sid") if vital_rows else None)

    return {
        "found": True,
        "waterfall": {
            "rid": resolved_rid or None,
            "trace_id": resolved_trace or None,
            "edge_sid": resolved_sid or None,
            "spans": spans,
            "errors": errors,
            "vitals": vitals,
            "cmcd": cmcd,
        },
    }


rum_events = rum_live_events
