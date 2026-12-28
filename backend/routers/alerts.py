"""Alerts and Saved Views router."""

from __future__ import annotations

import logging
import os
import threading
import time
from collections import OrderedDict
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, Response

from backend import config as svcconfig
from backend.core.cache_state import ch_ratio
from backend.core.clickhouse import get_clickhouse_client
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.fos_client import _safe_table_name, get_source_for_service
from backend.core.request_context import get_service_id, require_admin
from backend.core.share_db import filter_saved_views_for_pii
from backend.high_scale._common import visible_publication_fence_sql
from backend.high_scale.ingest_controller import get_high_scale_service_registry
from backend.models.common import (
    DEFAULT_ERROR_RESPONSES,
    Alert,
    AlertEvaluateData,
    AlertEvaluateRequest,
    AlertEvaluateResponse,
    AlertEvaluateResultItem,
    AlertListResponse,
    AlertPreviewResponse,
    AlertResponse,
    AlertTestWebhookData,
    AlertTestWebhookRequest,
    AlertTestWebhookResponse,
    SavedView,
    SavedViewRecord,
    ViewSaveResponse,
    _ToggleBody,
)
from backend.repositories import assets as repo
from backend.utils.auth import (
    analyst_allowed_services as _analyst_allowed_services,
)
from backend.utils.auth import (
    mask_ips_for,
    require_owned_row,
    require_service_in_scope,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.http_cache import (
    METADATA_CACHE_CONTROL,
    METADATA_SURROGATE_CONTROL,
    cached_json_response,
)
from backend.utils.router_utils import (
    not_found,
    redact_error_text,
    require_service_id,
    sync_admin_state,
)
from backend.utils.webhook_url import validate_webhook_url_syntax

logger = logging.getLogger(__name__)

alerts_router = APIRouter(prefix="/api/alerts", tags=["alerts"], responses=DEFAULT_ERROR_RESPONSES)
router = alerts_router

AlertStatusFilter = Literal["all", "alerting", "ok", "muted"]


def validate_webhook_url(url: str) -> str:
    """Validate a webhook/notification channel URL to prevent SSRF."""
    try:
        return validate_webhook_url_syntax(url)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail={"error": "invalid_webhook_url", "message": redact_error_text(str(exc))},
        ) from exc


def _validate_alert_urls(alert: Alert) -> None:
    if alert.webhook_url:
        validate_webhook_url(alert.webhook_url)
    for ch in alert.channels or []:
        ch_url = ch.get("url") if isinstance(ch, dict) else getattr(ch, "url", None)
        if ch_url:
            validate_webhook_url(ch_url)


def _require_admin_mutation(request: Request) -> None:
    """Reject mutations from Analyst Path B sessions (defense-in-depth behind RemoteAccessMiddleware)."""
    if _analyst_allowed_services(request) is not None:
        raise HTTPException(
            status_code=403,
            detail={"error": "admin_only", "message": "Alert mutations require admin access."},
        )


def _filter_alerts_by_status(alerts: list[dict[str, Any]], status: AlertStatusFilter | None) -> list[dict[str, Any]]:
    if not status or status == "all":
        return alerts
    if status == "muted":
        return [a for a in alerts if not a.get("enabled", True)]
    if status == "alerting":
        return [a for a in alerts if a.get("enabled", True) and bool(a.get("is_alerting"))]
    if status == "ok":
        return [a for a in alerts if a.get("enabled", True) and not bool(a.get("is_alerting"))]
    return alerts


def _alert_list(alerts: list[dict[str, Any]]) -> AlertListResponse:
    eval_timestamps = [str(a["last_evaluated_at"]) for a in alerts if a.get("last_evaluated_at")]
    evaluated_at = max(eval_timestamps) if eval_timestamps else None
    resp: AlertListResponse = AlertListResponse.with_telemetry(data=alerts, evaluated_at=evaluated_at)
    return resp


@alerts_router.get("/", response_model=AlertListResponse)
@alerts_router.get("", response_model=AlertListResponse, include_in_schema=False)
def list_all_alerts(
    request: Request,
    limit: int = Query(default=500, ge=1, le=2000, description="Max alerts to return; oldest dropped."),
    status: AlertStatusFilter | None = Query(
        default=None,
        description="Optional filter by alert state: all, alerting, ok, or muted.",
    ),
) -> AlertListResponse:
    """Return alerts visible to the caller."""
    allowed = _analyst_allowed_services(request)
    alerts = repo.get_alerts(limit=limit)
    if allowed is not None:
        alerts = [a for a in alerts if a.get("service_id") in allowed]
    alerts = _filter_alerts_by_status(alerts, status)
    return _alert_list(alerts)


@alerts_router.get("/{service_id}", response_model=AlertListResponse)
def list_service_alerts(
    service_id: str,
    request: Request,
    limit: int = Query(default=500, ge=1, le=2000, description="Max alerts to return."),
    status: AlertStatusFilter | None = Query(
        default=None,
        description="Optional filter by alert state: all, alerting, ok, or muted.",
    ),
) -> AlertListResponse:
    """Return alerts for one service. Analyst gets 403 if the service isn't in their invite."""
    require_service_in_scope(request, service_id)
    alerts = repo.get_alerts(service_id)[:limit]
    alerts = _filter_alerts_by_status(alerts, status)
    return _alert_list(alerts)


def _reload_scheduler_best_effort() -> None:
    try:
        from backend.cron.scheduler import get_scheduler

        get_scheduler().reload()
    except Exception:
        logger.debug("alerts: scheduler reload failed (ignored)", exc_info=True)


@alerts_router.post("/", response_model=AlertResponse, status_code=201)
@alerts_router.post("", response_model=AlertResponse, status_code=201, include_in_schema=False)
def create_alert(alert: Alert, request: Request) -> AlertResponse:
    """Create an alert."""
    require_service_in_scope(request, alert.service_id)
    _require_admin_mutation(request)
    _validate_alert_urls(alert)
    res = repo.save_alert(alert)
    sync_admin_state(alert.service_id)
    _reload_scheduler_best_effort()
    resp: AlertResponse = AlertResponse.with_telemetry(data=res)
    return resp


_ALERT_PREVIEW_CACHE: BoundedTTLCache[tuple[Any, ...], dict[str, Any]] = BoundedTTLCache(
    maxsize=256, ttl_seconds=300.0, name="alerts._ALERT_PREVIEW_CACHE"
)
CacheRegistry.register("alerts._ALERT_PREVIEW_CACHE", _ALERT_PREVIEW_CACHE)


def _resolve_ch_client(service_id: str) -> Any:
    hs_service = get_high_scale_service_registry().resolve(service_id)
    if hs_service is not None:
        return hs_service.client
    return get_clickhouse_client()


def _ch_metric_expr(metric: str, status_codes: list[int] | None = None, *, table: str | None = None) -> str:
    codes = [int(c) for c in (status_codes or []) if isinstance(c, int)]
    codes_sql = f"({', '.join(str(c) for c in codes)})" if codes else "(0)"
    is_v2 = (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE
    status_col = "ifNull(toInt32(`_cf_status`), 0)" if is_v2 else "toInt32OrZero(custom_fields['status'])"
    if metric == "requests":
        return "count()"
    if metric == "5xx":
        return f"countIf({status_col} >= 500)"
    if metric == "5xx_rate":
        return f"if(count() = 0, 0.0, countIf({status_col} >= 500) * 100.0 / count())"
    if metric == "4xx":
        return f"countIf({status_col} >= 400 AND {status_col} <= 499)"
    if metric == "4xx_rate":
        return f"if(count() = 0, 0.0, countIf({status_col} >= 400 AND {status_col} <= 499) * 100.0 / count())"
    if metric == "specific_status":
        return f"countIf({status_col} IN {codes_sql})" if codes else "0"
    if metric == "specific_status_rate":
        return f"if(count() = 0, 0.0, countIf({status_col} IN {codes_sql}) * 100.0 / count())" if codes else "0.0"
    if metric in ("p95_latency", "latency_p95"):
        if is_v2:
            return "coalesce(quantile(0.95)(toFloat64(`_cf_elapsed`)) / 1000.0, 0.0)"
        return "coalesce(quantile(0.95)(toFloat64OrNull(custom_fields['elapsed'])) / 1000.0, 0.0)"
    if metric == "hit_rate":
        return ch_ratio("hit_ratio", "custom_fields['cache']", scale=100.0)
    if metric in ("throughput", "bandwidth"):
        if is_v2:
            return "coalesce(sum(toFloat64(ifNull(`_cf_resp_bytes`, 0))), 0.0)"
        return "coalesce(sum(toFloat64OrZero(custom_fields['resp_bytes'])), 0.0)"
    if metric == "ttfb":
        if is_v2:
            return "coalesce(quantile(0.95)(toFloat64(`_cf_ottfb`)) / 1000.0, 0.0)"
        return "coalesce(quantile(0.95)(toFloat64OrNull(custom_fields['ottfb'])) / 1000.0, 0.0)"
    if metric == "req_size":
        if is_v2:
            return (
                "coalesce(avg(toFloat64(ifNull(`_cf_req_bytes`, 0)) "
                "+ toFloat64(ifNull(`_cf_req_header_bytes`, 0))), 0.0)"
            )
        return (
            "coalesce(avg(toFloat64OrZero(custom_fields['req_bytes']) "
            "+ toFloat64OrZero(custom_fields['req_header_bytes'])), 0.0)"
        )
    return "count()"


_ROLLUP_ALERT_METRICS = frozenset(
    {"requests", "5xx", "5xx_rate", "4xx", "4xx_rate", "specific_status", "specific_status_rate", "hit_rate"}
)


def _agg_dimension_for_metric(metric: str) -> str:
    return "cache" if metric == "hit_rate" else "status"


def _can_use_request_aggregates(metric: str, eval_scope: str, *, window_min: float = 1.0) -> bool:
    return eval_scope == "all" and metric in _ROLLUP_ALERT_METRICS and window_min >= 1.0


def _ch_agg_metric_expr(metric: str, status_codes: list[int] | None = None) -> str:
    from backend.core.cache_state import ch_ratio_predicates

    codes = [int(c) for c in (status_codes or []) if isinstance(c, int)]
    codes_sql = f"({', '.join(str(c) for c in codes)})" if codes else "(0)"
    status_col = "toInt32OrZero(value)"
    if metric == "requests":
        return "sum(request_count)"
    if metric == "5xx":
        return f"sumIf(request_count, {status_col} >= 500)"
    if metric == "5xx_rate":
        return (
            f"if(sum(request_count) = 0, 0.0, sumIf(request_count, {status_col} >= 500) * 100.0 / sum(request_count))"
        )
    if metric == "4xx":
        return f"sumIf(request_count, {status_col} >= 400 AND {status_col} <= 499)"
    if metric == "4xx_rate":
        return (
            f"if(sum(request_count) = 0, 0.0, "
            f"sumIf(request_count, {status_col} >= 400 AND {status_col} <= 499) * 100.0 / sum(request_count))"
        )
    if metric == "specific_status":
        return f"sumIf(request_count, {status_col} IN {codes_sql})" if codes else "0"
    if metric == "specific_status_rate":
        return (
            f"if(sum(request_count) = 0, 0.0, "
            f"sumIf(request_count, {status_col} IN {codes_sql}) * 100.0 / sum(request_count))"
            if codes
            else "0.0"
        )
    if metric == "hit_rate":
        num_pred, den_pred = ch_ratio_predicates("hit_ratio", "value")
        return (
            f"if(sumIf(request_count, {den_pred}) = 0, 0.0, "
            f"sumIf(request_count, {num_pred}) * 100.0 / sumIf(request_count, {den_pred}))"
        )
    raise ValueError(f"Metric {metric!r} is not supported on request_aggregates")


def _agg_hourly_source_sql(
    client: Any,
    service_id: str,
    agg_table: str,
    agg_fence: str,
    start_dt: datetime,
    end_dt: datetime,
    *,
    dimension: str = "status",
    strict_start: bool = False,
    inclusive_end: bool = True,
    extra_where: str = "",
) -> tuple[str, dict[str, Any]] | None:
    from backend.high_scale.aggregate_query import (
        can_use_hourly_rollup,
        hourly_rollup_params,
        hourly_rollup_sql,
    )
    from backend.utils.date_utils import ensure_utc, floor_utc_hour

    start_utc = ensure_utc(start_dt)
    end_utc = ensure_utc(end_dt)
    start_floor = start_utc.replace(second=0, microsecond=0)
    start_min = start_floor + timedelta(minutes=1) if strict_start else start_floor
    end_floor = end_utc.replace(second=0, microsecond=0)
    end_excl = (
        end_floor + timedelta(minutes=1)
        if inclusive_end
        else (end_floor if end_floor == end_utc else end_floor + timedelta(minutes=1))
    )
    if start_min >= end_excl:
        return None
    raw_bounds = can_use_hourly_rollup(client, "request", start_min, end_excl)
    if raw_bounds is None:
        return None
    h_start = raw_bounds[0]
    h_end = min(raw_bounds[1], floor_utc_hour(end_excl))
    if h_start >= h_end:
        return None
    where_clause = f"dimension='{dimension}'{extra_where}"
    union_sql = hourly_rollup_sql(
        client,
        service_id,
        select="toStartOfHour(bucket_start) AS bucket_start, value, sum(request_count) AS request_count",
        where=where_clause,
        group_by="bucket_start, value",
    )
    edge_parts: list[str] = []
    edge_params: dict[str, Any] = {}
    if start_min < h_start:
        edge_parts.append("(bucket_start >= {agg_start:DateTime64(3)} AND bucket_start < {h_start:DateTime64(3)})")
        edge_params["agg_start"] = start_min
    if h_end < end_excl:
        edge_parts.append("(bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {agg_end:DateTime64(3)})")
        edge_params["agg_end"] = end_excl
    if edge_parts:
        union_sql += (
            f" UNION ALL SELECT toStartOfHour(bucket_start) AS bucket_start, value, "
            f"sum(request_count) AS request_count FROM {agg_table} "
            f"WHERE service_id={{service_id:String}} AND {where_clause} "
            f"AND ({' OR '.join(edge_parts)}) AND {agg_fence} "
            "GROUP BY bucket_start, value"
        )
    return union_sql, {**hourly_rollup_params(h_start, h_end), **edge_params}


def _ch_scope_clause(eval_scope: str, *, table: str | None = None) -> str:
    is_v2 = (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE
    if eval_scope == "edge":
        return " AND `_cf_edge` = 1" if is_v2 else " AND lower(custom_fields['edge']) IN ('true', '1')"
    if eval_scope == "origin":
        return " AND `_cf_edge` = 0" if is_v2 else " AND lower(custom_fields['edge']) IN ('false', '0')"
    return ""


_METRIC_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "p95_latency": ("elapsed",),
    "latency_p95": ("elapsed",),
    "hit_rate": ("cache",),
    "throughput": ("resp_bytes",),
    "bandwidth": ("resp_bytes",),
    "ttfb": ("ottfb",),
    "req_size": ("req_bytes", "req_header_bytes"),
}


def _required_fields_for_alert(metric: str, eval_scope: str) -> tuple[str, ...]:
    req_fields = list(_METRIC_REQUIRED_FIELDS.get(metric, ()))
    if eval_scope in ("edge", "origin"):
        req_fields.append("edge")
    return tuple(req_fields)


def _missing_fields_for_alert(service_id: str, metric: str, eval_scope: str) -> list[str]:
    required = _required_fields_for_alert(metric, eval_scope)
    if not required:
        return []
    cfg = svcconfig.load_config(service_id)
    if cfg is None:
        return []
    active = set(svcconfig.active_log_field_ids(cfg))
    return [field for field in required if field not in active]


_ZSCORE_BASELINE_LOCK = threading.Lock()
_ZSCORE_BASELINE_CACHE: OrderedDict[tuple[Any, ...], tuple[float, float, float]] = OrderedDict()
_ZSCORE_BASELINE_TTL_S = 3600.0
_ZSCORE_BASELINE_MAX_ENTRIES = 512


def _evaluate_alert(
    service_id: str,
    src: dict[str, Any],
    alert: dict[str, Any],
    display_name: str = "",
    *,
    _tick_state: dict[str, Any] | None = None,
) -> tuple[bool, str | None, dict[str, Any] | None, str | None]:
    from backend.utils.date_utils import ensure_utc, parse_iso_utc

    if alert.get("alert_type") == "slo_burn":
        from backend.high_scale.alerts import evaluate_slo_burn_alert

        try:
            client = _resolve_ch_client(service_id)
            return evaluate_slo_burn_alert(service_id, alert, client, str(src.get("name") or service_id))
        except Exception as e:
            logger.error("Failed to evaluate SLO burn alert %s: %s", alert.get("id"), e)
            return False, None, None, None

    metric = str(alert.get("metric") or "requests")
    window = float(alert.get("window_min") or 5)
    eval_type = str(alert.get("evaluation_type") or "absolute")
    eval_scope = str(alert.get("evaluation_scope") or "all")
    comp_period = alert.get("comparison_period_min")
    status_codes = alert.get("status_codes")

    try:
        missing_fields = _missing_fields_for_alert(service_id, metric, eval_scope)
        if missing_fields:
            logger.info(
                "Skipping alert %s (%s) for %s: required log field(s) %s not enabled",
                alert.get("id"),
                metric,
                service_id,
                missing_fields,
            )
            return False, None, None, None
        client = _resolve_ch_client(service_id)
        use_agg = _can_use_request_aggregates(metric, eval_scope, window_min=window)
        agg_dim = _agg_dimension_for_metric(metric) if use_agg else "status"
        agg_table = ""
        agg_fence = ""
        facts_table = ""
        fence = ""
        if use_agg:
            from backend.core.clickhouse.constants import request_aggregates_read_table

            agg_table = request_aggregates_read_table()
            agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        else:
            facts_table = request_facts_read_table()
            fence = visible_publication_fence_sql("request", client=client, service_id=service_id, table=facts_table)
        now_utc = datetime.now(UTC)
        max_ts_dt: datetime | None = _tick_state.get("max_ts") if _tick_state is not None else None
        if max_ts_dt is None:
            if _tick_state is not None and _tick_state.get("no_data"):
                return False, None, None, None
            if use_agg:
                max_rows = client.execute(
                    f"SELECT max(bucket_start) AS max_ts, sum(request_count) AS cnt FROM {agg_table} "
                    f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                    "AND bucket_start >= toStartOfMinute({recent_floor:DateTime64(3)})",
                    {"service_id": service_id, "recent_floor": now_utc - timedelta(minutes=31)},
                )
            else:
                max_rows = client.execute(
                    f"SELECT max(event_timestamp) AS max_ts, count() AS cnt FROM {facts_table} "
                    f"WHERE service_id={{service_id:String}} AND {fence} "
                    f"AND event_timestamp >= {{recent_floor:DateTime64(3)}}",
                    {"service_id": service_id, "recent_floor": now_utc - timedelta(minutes=31)},
                )
            if not max_rows or not int(max_rows[0].get("cnt") or 0):
                if _tick_state is not None:
                    _tick_state["no_data"] = True
                return False, None, None, None
            raw_max_ts = max_rows[0].get("max_ts")
            if not raw_max_ts:
                if _tick_state is not None:
                    _tick_state["no_data"] = True
                return False, None, None, None
            max_ts_dt = parse_iso_utc(str(raw_max_ts)) if isinstance(raw_max_ts, str) else ensure_utc(raw_max_ts)
            if max_ts_dt is None or (now_utc - max_ts_dt) > timedelta(minutes=30):
                if _tick_state is not None:
                    _tick_state["no_data"] = True
                return False, None, None, None
            if _tick_state is not None:
                _tick_state["max_ts"] = max_ts_dt

        agg_expr = (
            _ch_agg_metric_expr(metric, status_codes)
            if use_agg
            else _ch_metric_expr(metric, status_codes, table=facts_table)
        )
        scope_clause = _ch_scope_clause(eval_scope, table=facts_table) if not use_agg else ""

        def _query_window(start_dt: datetime, end_dt: datetime) -> tuple[float, int]:
            if use_agg:
                hourly = _agg_hourly_source_sql(
                    client,
                    service_id,
                    agg_table,
                    agg_fence,
                    start_dt,
                    end_dt,
                    dimension=agg_dim,
                    strict_start=True,
                    inclusive_end=True,
                )
                if hourly is not None:
                    union_sql, h_params = hourly
                    rows = client.execute(
                        f"SELECT {agg_expr} AS val, sum(request_count) AS req_count FROM ({union_sql})",
                        {"service_id": service_id, "start": start_dt, "end": end_dt, **h_params},
                    )
                else:
                    rows = client.execute(
                        f"SELECT {agg_expr} AS val, sum(request_count) AS req_count FROM {agg_table} "
                        f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                        "AND bucket_start > {start:DateTime64(3)} AND bucket_start <= {end:DateTime64(3)}",
                        {"service_id": service_id, "start": start_dt, "end": end_dt},
                    )
            else:
                rows = client.execute(
                    f"SELECT {agg_expr} AS val, count() AS req_count FROM {facts_table} "
                    f"WHERE service_id={{service_id:String}} AND {fence} "
                    f"AND event_timestamp >= {{start:DateTime64(3)}} AND event_timestamp <= {{end:DateTime64(3)}}"
                    f"{scope_clause}",
                    {"service_id": service_id, "start": start_dt, "end": end_dt},
                )
            row = rows[0] if rows else {}
            return float(row.get("val") or 0.0), int(row.get("req_count") or 0)

        val, req_count = _query_window(max_ts_dt - timedelta(minutes=window), max_ts_dt)

        if eval_type in ("relative_increase", "relative_decrease") and comp_period:
            if req_count < 10:
                return False, None, None, None
            hist_val, _ = _query_window(
                max_ts_dt - timedelta(minutes=float(comp_period) + window),
                max_ts_dt - timedelta(minutes=float(comp_period)),
            )
            if hist_val == 0:
                return False, None, None, None
            if eval_type == "relative_increase":
                val = ((val - hist_val) / hist_val) * 100.0
            else:
                val = ((hist_val - val) / hist_val) * 100.0
        elif eval_type == "anomaly_zscore":
            days = int(alert.get("baseline_period_days") or 7)
            zscore_thresh = float(alert.get("zscore_threshold") or 3.0)
            status_key = tuple(sorted(str(c) for c in (status_codes or ())))
            zkey = (
                id(client),
                service_id,
                metric,
                status_key,
                eval_scope,
                days,
                max_ts_dt.strftime("%Y-%m-%dT%H"),
                agg_table if use_agg else facts_table,
            )
            cached_z: tuple[float, float] | None = None
            now_mono = time.monotonic()
            with _ZSCORE_BASELINE_LOCK:
                entry = _ZSCORE_BASELINE_CACHE.get(zkey)
                if entry is not None and (now_mono - entry[2]) < _ZSCORE_BASELINE_TTL_S:
                    _ZSCORE_BASELINE_CACHE.move_to_end(zkey)
                    cached_z = (entry[0], entry[1])
            if cached_z is not None:
                mean_float, stddev_val = cached_z
            else:
                base_start = max_ts_dt - timedelta(days=days)
                base_end = max_ts_dt - timedelta(hours=1)
                base_params: dict[str, Any] = {
                    "service_id": service_id,
                    "start": base_start,
                    "end": base_end,
                    "target_hour": max_ts_dt.hour,
                }
                if use_agg:
                    hourly_base = _agg_hourly_source_sql(
                        client,
                        service_id,
                        agg_table,
                        agg_fence,
                        base_start,
                        base_end,
                        dimension=agg_dim,
                        extra_where=" AND toHour(bucket_start) = {target_hour:UInt8}",
                    )
                    if hourly_base is not None:
                        union_sql, h_params = hourly_base
                        base_rows = client.execute(
                            "SELECT avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                            f"SELECT toStartOfHour(bucket_start) AS hr, {agg_expr} AS val FROM ({union_sql}) "
                            "GROUP BY hr)",
                            {**base_params, **h_params},
                        )
                    else:
                        base_rows = client.execute(
                            "SELECT avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                            f"SELECT toStartOfHour(bucket_start) AS hr, {agg_expr} AS val FROM {agg_table} "
                            f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                            "AND bucket_start >= toStartOfMinute({start:DateTime64(3)}) "
                            "AND bucket_start <= {end:DateTime64(3)} "
                            "AND toHour(bucket_start) = {target_hour:UInt8} GROUP BY hr)",
                            base_params,
                        )
                else:
                    base_rows = client.execute(
                        f"SELECT avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                        f"SELECT toStartOfHour(event_timestamp) AS hr, {agg_expr} AS val FROM {facts_table} "
                        f"WHERE service_id={{service_id:String}} AND {fence} "
                        f"AND event_timestamp >= {{start:DateTime64(3)}} AND event_timestamp <= {{end:DateTime64(3)}} "
                        f"AND toHour(event_timestamp) = {{target_hour:UInt8}}{scope_clause} GROUP BY hr)",
                        base_params,
                    )
                base_row = base_rows[0] if base_rows else {}
                mean_val = base_row.get("mean_val")
                if mean_val is None:
                    return False, None, None, None
                mean_float = float(mean_val)
                stddev_val = float(base_row.get("stddev_val") or 0.0001) or 0.0001
                with _ZSCORE_BASELINE_LOCK:
                    _ZSCORE_BASELINE_CACHE[zkey] = (mean_float, stddev_val, now_mono)
                    _ZSCORE_BASELINE_CACHE.move_to_end(zkey)
                    while len(_ZSCORE_BASELINE_CACHE) > _ZSCORE_BASELINE_MAX_ENTRIES:
                        _ZSCORE_BASELINE_CACHE.popitem(last=False)
            val = (val - mean_float) / stddev_val
            alert["operator"] = ">"
            alert["threshold"] = zscore_thresh
    except Exception as e:
        logger.error("Failed to evaluate alert %s: %s", alert.get("id"), e)
        return False, None, None, None

    op = str(alert.get("operator") or ">")
    thresh = float(alert.get("threshold") or 0.0)
    triggered = False
    if op == ">":
        triggered = val > thresh
    elif op == "<":
        triggered = val < thresh
    elif op == ">=":
        triggered = val >= thresh
    elif op == "<=":
        triggered = val <= thresh

    if triggered and req_count < 50 and eval_type != "absolute":
        return False, None, None, None

    if triggered:
        if alert.get("last_triggered_at"):
            try:
                last = parse_iso_utc(str(alert["last_triggered_at"])) or datetime.fromtimestamp(0, tz=UTC)
                last = ensure_utc(last)
                if now_utc - last < timedelta(hours=1):
                    return False, None, None, None
            except ValueError:
                pass

        webhook_payload: dict[str, Any] | None = None
        if alert.get("webhook_url"):
            s_id = service_id or str(alert.get("service_id") or "")
            disp = display_name or str(src.get("name") or s_id)
            manage_link = f"https://manage.fastly.com/configure/services/{s_id}" if s_id else "Unknown"
            if eval_type == "relative_increase":
                msg_val = f"increased by {val:.1f}% vs {comp_period}m ago"
            elif eval_type == "relative_decrease":
                msg_val = f"decreased by {val:.1f}% vs {comp_period}m ago"
            else:
                msg_val = f"is {val:.2f}"
            webhook_payload = {
                "text": (
                    "🚨 *Fastly Alert Triggered*\n"
                    f"*Name:* {alert['name']}\n"
                    f"*Metric:* {metric} {msg_val} (Threshold: {op} {thresh})\n"
                    f"*Service:* {disp}\n"
                    f"*Manage:* {manage_link}\n"
                    f"*Window:* Last {window} minutes"
                )
            }
        max_ts_str = max_ts_dt.isoformat()
        return True, alert.get("webhook_url"), webhook_payload, max_ts_str

    return False, None, None, None


def _alert_preview_cache_key(
    src: dict[str, Any],
    table_name: str,
    alert: Alert,
    lookback_hours: int,
    anchor_iso: str | None = None,
    clamp_key: str = "",
) -> tuple[Any, ...]:
    if anchor_iso is None and src:
        try:
            svc_status = svcconfig.get_status(src.get("name") or src.get("service_id") or "") or {}
            anchor_iso = str(svc_status.get("latest_log_at") or "")
        except Exception:
            anchor_iso = ""
    status_codes = getattr(alert, "status_codes", None)
    alert_type = str(getattr(alert, "alert_type", None) or "standard")
    cfg = getattr(alert, "config", None) or {}
    return (
        str(src.get("name") or src.get("service_id") or table_name),
        str(table_name),
        str(anchor_iso or ""),
        int(lookback_hours),
        alert_type,
        float(cfg.get("slo_objective", 0.999)) if alert_type == "slo_burn" else 0.0,
        str(alert.metric),
        float(alert.window_min or 0),
        str(getattr(alert, "evaluation_type", "absolute")),
        str(getattr(alert, "evaluation_scope", "all")),
        float(getattr(alert, "comparison_period_min", None) or 0),
        tuple(sorted(status_codes)) if status_codes else (),
        int(getattr(alert, "baseline_period_days", 7) or 7),
        float(getattr(alert, "zscore_threshold", 3.0) or 3.0),
        clamp_key,
        request_facts_read_table(),
    )


def get_cached_alert_preview(
    src: dict[str, Any],
    table_name: str,
    alert: Alert,
    lookback_hours: int,
    clamp_key: str = "",
) -> dict[str, Any] | None:
    if os.getenv("PYTEST_CURRENT_TEST"):
        return None
    key = _alert_preview_cache_key(src, table_name, alert, lookback_hours, clamp_key=clamp_key)
    cached = _ALERT_PREVIEW_CACHE.get(key)
    if cached is None:
        return None
    return {k: (list(v) if isinstance(v, list) else v) for k, v in cached.items()}


def _preview_alert_series(
    service_id: str,
    src: dict[str, Any],
    table_name: str,
    alert: Alert,
    lookback_hours: int,
    *,
    clamp_start: str | None = None,
    clamp_end: str | None = None,
    clamp_key: str = "",
) -> dict[str, Any]:
    from backend.utils.date_utils import ensure_utc, parse_iso_utc, safe_iso

    cached = get_cached_alert_preview(src, table_name, alert, lookback_hours, clamp_key=clamp_key)
    if cached is not None:
        return cached

    clamp_start_dt = parse_iso_utc(clamp_start) if clamp_start else None
    clamp_end_dt = parse_iso_utc(clamp_end) if clamp_end else None

    if getattr(alert, "alert_type", None) == "slo_burn":
        from backend.core.clickhouse.constants import request_aggregates_read_table

        cfg = getattr(alert, "config", None) or {}
        objective = max(0.0, min(0.999999, float(cfg.get("slo_objective", 0.999))))
        fast_burn_pct = 14.4 * (1.0 - objective) * 100.0
        lookback_mins = min(int(lookback_hours * 60), 720 * 60)
        client = _resolve_ch_client(service_id)
        agg_table = request_aggregates_read_table()
        fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        slo_anchor_dt: datetime | None = None
        try:
            max_rows = client.execute(
                f"SELECT toStartOfFiveMinutes(bucket_start) AS max_ts FROM {agg_table} "
                "WHERE service_id = {service_id:String} "
                "AND dimension = 'status' "
                f"AND {fence} "
                "ORDER BY bucket_start DESC LIMIT 1",
                {"service_id": service_id},
            )
            if max_rows and max_rows[0].get("max_ts"):
                raw_max = max_rows[0]["max_ts"]
                slo_anchor_dt = parse_iso_utc(str(raw_max)) if isinstance(raw_max, str) else ensure_utc(raw_max)
        except Exception:
            slo_anchor_dt = None
        if slo_anchor_dt is None:
            slo_anchor_dt = datetime.now(UTC)
        if clamp_end_dt is not None:
            slo_anchor_dt = min(slo_anchor_dt, clamp_end_dt)
        slo_start_dt = slo_anchor_dt - timedelta(minutes=lookback_mins)
        if clamp_start_dt is not None:
            slo_start_dt = max(slo_start_dt, clamp_start_dt)
        try:
            series_rows = client.execute(
                "SELECT toStartOfFiveMinutes(bucket_start) AS ts, "
                "if(sum(request_count) > 0, sumIf(request_count, toInt32OrZero(value) >= 500) * 100.0 / sum(request_count), 0.0) AS val "
                f"FROM {agg_table} "
                "WHERE service_id = {service_id:String} "
                "AND dimension = 'status' "
                "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} + INTERVAL 5 MINUTE "
                f"AND {fence} "
                "GROUP BY ts "
                "HAVING ts >= {start:DateTime64(3)} AND ts <= {end:DateTime64(3)} "
                "ORDER BY ts ASC",
                {
                    "service_id": service_id,
                    "start": slo_start_dt,
                    "end": slo_anchor_dt,
                },
            )
        except Exception:
            series_rows = []
        times = [safe_iso(r.get("ts")) for r in (series_rows or [])]
        values = [float(r.get("val") or 0.0) for r in (series_rows or [])]
        res_slo: dict[str, Any] = {
            "times": times,
            "values": values,
            "type": "absolute",
            **({"threshold_values": [fast_burn_pct] * len(times)} if times else {}),
        }
        if not os.getenv("PYTEST_CURRENT_TEST"):
            key = _alert_preview_cache_key(src, table_name, alert, lookback_hours, clamp_key=clamp_key)
            _ALERT_PREVIEW_CACHE[key] = {k: (list(v) if isinstance(v, list) else v) for k, v in res_slo.items()}
        return res_slo

    metric = str(alert.metric)
    window = float(alert.window_min or 5)
    eval_type = str(getattr(alert, "evaluation_type", "absolute") or "absolute")
    eval_scope = str(getattr(alert, "evaluation_scope", "all") or "all")
    comp_period = getattr(alert, "comparison_period_min", None)
    status_codes = getattr(alert, "status_codes", None)

    lookback_mins = int(lookback_hours * 60)
    if eval_type in ("relative_increase", "relative_decrease") and comp_period:
        lookback_mins = max(lookback_mins, int(comp_period + window + 60))
    lookback_mins = min(lookback_mins, 720 * 60)

    use_agg = _can_use_request_aggregates(metric, eval_scope)
    agg_dim = _agg_dimension_for_metric(metric) if use_agg else "status"
    ts_col = "bucket_start" if use_agg else "event_timestamp"
    if lookback_mins <= 180:
        bucket_expr = f"toStartOfMinute({ts_col})"
    elif lookback_mins <= 1440:
        bucket_expr = f"toStartOfFifteenMinutes({ts_col})"
    else:
        bucket_expr = f"toStartOfHour({ts_col})"

    client = _resolve_ch_client(service_id)
    agg_table = ""
    agg_fence = ""
    facts_table = ""
    fence = ""
    if use_agg:
        from backend.core.clickhouse.constants import request_aggregates_read_table

        agg_table = request_aggregates_read_table()
        agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
    else:
        facts_table = request_facts_read_table()
        fence = visible_publication_fence_sql("request", client=client, service_id=service_id, table=facts_table)

    agg_expr = (
        _ch_agg_metric_expr(metric, status_codes)
        if use_agg
        else _ch_metric_expr(metric, status_codes, table=facts_table)
    )
    scope_clause = _ch_scope_clause(eval_scope, table=facts_table) if not use_agg else ""

    latest_iso: str | None = None
    anchor_dt: datetime | None = None
    try:
        svc_status = svcconfig.get_status(service_id) or {}
        latest_iso = svc_status.get("latest_log_at")
        anchor_dt = parse_iso_utc(latest_iso) if latest_iso else None
    except Exception:
        anchor_dt = None

    if anchor_dt is None:
        if use_agg:
            max_rows = client.execute(
                f"SELECT bucket_start AS max_ts FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                "ORDER BY bucket_start DESC LIMIT 1",
                {"service_id": service_id},
            )
            if max_rows and max_rows[0].get("max_ts"):
                raw_max = max_rows[0]["max_ts"]
                anchor_dt = parse_iso_utc(str(raw_max)) if isinstance(raw_max, str) else ensure_utc(raw_max)
        else:
            max_rows = client.execute(
                f"SELECT max(event_timestamp) AS max_ts, count() AS cnt FROM {facts_table} "
                f"WHERE service_id={{service_id:String}} AND {fence}",
                {"service_id": service_id},
            )
            if max_rows and int(max_rows[0].get("cnt") or 0) > 0 and max_rows[0].get("max_ts"):
                raw_max = max_rows[0]["max_ts"]
                anchor_dt = parse_iso_utc(str(raw_max)) if isinstance(raw_max, str) else ensure_utc(raw_max)

    if anchor_dt is None:
        return {
            "times": [],
            "values": [],
            "type": "anomaly_zscore" if eval_type == "anomaly_zscore" else "absolute",
        }

    if clamp_end_dt is not None:
        anchor_dt = min(anchor_dt, clamp_end_dt)
    series_start_dt = anchor_dt - timedelta(minutes=lookback_mins)
    if clamp_start_dt is not None:
        series_start_dt = max(series_start_dt, clamp_start_dt)

    def _query_preview_series(start_dt: datetime, end_dt: datetime) -> list[dict[str, Any]]:
        base_params = {"service_id": service_id, "start": start_dt, "end": end_dt}
        if use_agg:
            if lookback_mins > 1440:
                hourly = _agg_hourly_source_sql(
                    client, service_id, agg_table, agg_fence, start_dt, end_dt, dimension=agg_dim
                )
                if hourly is not None:
                    union_sql, h_params = hourly
                    return list(
                        client.execute(
                            f"SELECT toStartOfHour(bucket_start) AS ts, {agg_expr} AS val FROM ({union_sql}) "
                            "GROUP BY ts ORDER BY ts ASC",
                            {**base_params, **h_params},
                        )
                        or []
                    )
            return list(
                client.execute(
                    f"SELECT {bucket_expr} AS ts, {agg_expr} AS val FROM {agg_table} "
                    f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                    "AND bucket_start >= toStartOfMinute({start:DateTime64(3)}) "
                    "AND bucket_start <= {end:DateTime64(3)} GROUP BY ts ORDER BY ts ASC",
                    base_params,
                )
                or []
            )
        return list(
            client.execute(
                f"SELECT {bucket_expr} AS ts, {agg_expr} AS val FROM {facts_table} "
                f"WHERE service_id={{service_id:String}} AND {fence} "
                f"AND event_timestamp >= {{start:DateTime64(3)}} AND event_timestamp <= {{end:DateTime64(3)}}"
                f"{scope_clause} GROUP BY ts ORDER BY ts ASC",
                base_params,
            )
            or []
        )

    series_rows = _query_preview_series(series_start_dt, anchor_dt)
    times = [safe_iso(r.get("ts")) for r in series_rows]
    values = [float(r.get("val") or 0.0) for r in series_rows]
    res: dict[str, Any] = {
        "times": times,
        "values": values,
        "type": "anomaly_zscore" if eval_type == "anomaly_zscore" else "absolute",
    }

    if eval_type == "anomaly_zscore":
        days = max(1, min(int(getattr(alert, "baseline_period_days", 7) or 7), 90))
        zscore_thresh = float(getattr(alert, "zscore_threshold", 3.0) or 3.0)
        base_start_dt = anchor_dt - timedelta(days=days)
        if clamp_start_dt is not None:
            base_start_dt = max(base_start_dt, clamp_start_dt)
        base_end_dt = anchor_dt - timedelta(hours=1)
        base_params = {"service_id": service_id, "start": base_start_dt, "end": base_end_dt}
        if use_agg:
            hourly_base = _agg_hourly_source_sql(
                client, service_id, agg_table, agg_fence, base_start_dt, base_end_dt, dimension=agg_dim
            )
            if hourly_base is not None:
                union_sql, h_params = hourly_base
                base_rows = client.execute(
                    "SELECT toHour(ts) AS hr, avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                    f"SELECT toStartOfHour(bucket_start) AS ts, {agg_expr} AS val FROM ({union_sql}) "
                    "GROUP BY ts) GROUP BY hr",
                    {**base_params, **h_params},
                )
            else:
                base_rows = client.execute(
                    "SELECT toHour(ts) AS hr, avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                    f"SELECT toStartOfHour(bucket_start) AS ts, {agg_expr} AS val FROM {agg_table} "
                    f"WHERE service_id={{service_id:String}} AND dimension='{agg_dim}' AND {agg_fence} "
                    "AND bucket_start >= toStartOfMinute({start:DateTime64(3)}) "
                    "AND bucket_start <= {end:DateTime64(3)} GROUP BY ts) GROUP BY hr",
                    base_params,
                )
        else:
            base_rows = client.execute(
                f"SELECT toHour(ts) AS hr, avg(val) AS mean_val, stddevSamp(val) AS stddev_val FROM ("
                f"SELECT toStartOfHour(event_timestamp) AS ts, {agg_expr} AS val FROM {facts_table} "
                f"WHERE service_id={{service_id:String}} AND {fence} "
                f"AND event_timestamp >= {{start:DateTime64(3)}} AND event_timestamp <= {{end:DateTime64(3)}}"
                f"{scope_clause} GROUP BY ts) GROUP BY hr",
                base_params,
            )
        baseline_map = {
            int(r.get("hr") or 0): (float(r.get("mean_val") or 0.0), float(r.get("stddev_val") or 0.0))
            for r in (base_rows or [])
        }
        baseline_means: list[float] = []
        baseline_thresholds: list[float] = []
        for r in series_rows:
            dt = r.get("ts")
            hr = dt.hour if (dt and hasattr(dt, "hour")) else 0
            mean_val, stddev_val = baseline_map.get(hr, (0.0, 0.0))
            stddev_val = stddev_val or 0.0001
            baseline_means.append(mean_val)
            baseline_thresholds.append(mean_val + zscore_thresh * stddev_val)
        res["hist_values"] = baseline_means
        res["threshold_values"] = baseline_thresholds

    if eval_type in ("relative_increase", "relative_decrease") and comp_period:
        res["type"] = "relative"
        hist_start_dt = anchor_dt - timedelta(minutes=lookback_mins + float(comp_period))
        if clamp_start_dt is not None:
            hist_start_dt = max(hist_start_dt, clamp_start_dt)
        hist_rows = _query_preview_series(hist_start_dt, anchor_dt - timedelta(minutes=float(comp_period)))
        hist_map: dict[str, float] = {}
        for r in hist_rows or []:
            ts_val = r.get("ts")
            if isinstance(ts_val, datetime):
                shifted = ts_val + timedelta(minutes=float(comp_period))
                shifted_iso = safe_iso(shifted)
                if shifted_iso:
                    hist_map[shifted_iso] = float(r.get("val") or 0.0)
        res["hist_values"] = [hist_map.get(t or "", 0.0) for t in times]

    if not os.getenv("PYTEST_CURRENT_TEST"):
        key = _alert_preview_cache_key(
            src, table_name, alert, lookback_hours, anchor_iso=latest_iso, clamp_key=clamp_key
        )
        _ALERT_PREVIEW_CACHE[key] = {k: (list(v) if isinstance(v, list) else v) for k, v in res.items()}
    return res


@alerts_router.post("/evaluate", response_model=AlertEvaluateResponse)
def evaluate_alerts_endpoint(
    request: Request,
    body: AlertEvaluateRequest | None = Body(default=None),
    service_id: str | None = Depends(get_service_id),
) -> AlertEvaluateResponse:
    """Evaluate enabled alert rules on demand for the active service (Admin only)."""
    target_service_id = (body.service_id if body and body.service_id else None) or service_id
    target_service_id = require_service_id(target_service_id)

    require_service_in_scope(request, target_service_id)
    _require_admin_mutation(request)

    alerts = repo.get_alerts(target_service_id)
    if body and body.alert_id:
        alerts = [a for a in alerts if a.get("id") == body.alert_id]
    else:
        alerts = [a for a in alerts if a.get("enabled", True)]

    src = get_source_for_service(target_service_id) if alerts else None
    results: list[AlertEvaluateResultItem] = []
    triggered_count = 0
    eval_ts = datetime.now(UTC).isoformat()

    if alerts and src:
        for a in alerts:
            triggered = False
            triggered_ts: str | None = a.get("last_triggered_at")
            trig, _wh_url, _payload, max_ts_str = _evaluate_alert(
                target_service_id,
                src,
                dict(a),
            )
            if trig:
                triggered = True
                triggered_count += 1
                triggered_ts = max_ts_str or eval_ts
            if a.get("id"):
                repo.update_alert_evaluation_state(
                    target_service_id,
                    a["id"],
                    is_alerting=triggered,
                    evaluated_at=eval_ts,
                    triggered_ts=triggered_ts if triggered else None,
                )
            results.append(
                AlertEvaluateResultItem(
                    id=str(a.get("id") or ""),
                    name=str(a.get("name") or ""),
                    metric=str(a.get("metric") or ""),
                    triggered=triggered,
                    last_triggered_at=triggered_ts,
                )
            )
    else:
        for a in alerts:
            results.append(
                AlertEvaluateResultItem(
                    id=str(a.get("id") or ""),
                    name=str(a.get("name") or ""),
                    metric=str(a.get("metric") or ""),
                    triggered=False,
                    last_triggered_at=a.get("last_triggered_at"),
                )
            )

    resp: AlertEvaluateResponse = AlertEvaluateResponse.with_telemetry(
        data=AlertEvaluateData(
            service_id=target_service_id,
            evaluated=len(results),
            triggered=triggered_count,
            results=results,
            evaluated_at=datetime.now(UTC).isoformat(),
        )
    )
    return resp


@alerts_router.post("/preview", response_model=AlertPreviewResponse)
def preview_alert(
    alert: Alert,
    request: Request,
    lookback_hours: int = Query(default=24, ge=1, le=720),
) -> AlertPreviewResponse:
    require_service_in_scope(request, alert.service_id)
    analyst_session = getattr(request.state, "analyst_session", None)
    clamp_start: str | None = None
    clamp_end: str | None = None
    clamp_key = ""
    if analyst_session is not None:
        from backend.utils.remote_access import analyst_clamp_cache_key, clamp_or_400, get_analyst_time_bounds

        tb = get_analyst_time_bounds(request)
        clamp_start, clamp_end = clamp_or_400(tb, None, None, analyst_session=analyst_session)
        clamp_key = analyst_clamp_cache_key(
            getattr(analyst_session, "query_start_time", None),
            getattr(analyst_session, "query_end_time", None),
            getattr(analyst_session, "query_window_hours", None),
        )

    src = get_source_for_service(alert.service_id)
    if not src:
        raise HTTPException(status_code=404, detail=not_found("Service not found"))

    table_name = _safe_table_name(src["name"])

    try:
        if alert.alert_type != "slo_burn":
            missing = _missing_fields_for_alert(alert.service_id, alert.metric, alert.evaluation_scope)
            if missing:
                unavailable: AlertPreviewResponse = AlertPreviewResponse.with_telemetry(
                    error=f"Disabled log fields: {', '.join(missing)}"
                )
                return unavailable
        res = _preview_alert_series(
            alert.service_id,
            src,
            table_name,
            alert,
            lookback_hours,
            clamp_start=clamp_start,
            clamp_end=clamp_end,
            clamp_key=clamp_key,
        )
        resp: AlertPreviewResponse = AlertPreviewResponse.with_telemetry(data=res)
        return resp
    except Exception as e:
        logger.error(f"Preview failed: {e}")
        err_resp: AlertPreviewResponse = AlertPreviewResponse.with_telemetry(error=redact_error_text(e)[:500])
        return err_resp


@alerts_router.put("/{alert_id}", response_model=AlertResponse)
def update_alert(
    alert_id: str,
    alert: Alert,
    request: Request,
    service_id: str | None = Depends(get_service_id),
) -> AlertResponse:
    sid = alert.service_id or service_id
    sid = require_service_id(sid)
    require_service_in_scope(request, sid)
    _require_admin_mutation(request)
    _validate_alert_urls(alert)
    updated_alert = alert.model_copy(update={"id": alert_id, "service_id": sid})
    res = repo.save_alert(updated_alert)
    res.setdefault("service_id", sid)
    sync_admin_state(sid)
    _reload_scheduler_best_effort()
    resp: AlertResponse = AlertResponse.with_telemetry(data=res)
    return resp


@alerts_router.patch("/{alert_id}/enabled", response_model=AlertResponse)
def toggle_alert_enabled(
    alert_id: str,
    body: _ToggleBody,
    request: Request,
    service_id: str | None = Depends(get_service_id),
) -> AlertResponse:
    resolved_id = require_service_id(service_id)
    require_owned_row(request, resolved_id, alert_id, repo.get_alert_by_id)
    _require_admin_mutation(request)
    res = repo.toggle_alert(alert_id, body.enabled, resolved_id)
    res.setdefault("service_id", resolved_id)
    sync_admin_state(res.get("service_id"))
    _reload_scheduler_best_effort()
    resp: AlertResponse = AlertResponse.with_telemetry(data=res)
    return resp


@alerts_router.delete("/{alert_id}", status_code=204)
def delete_alert(
    alert_id: str,
    request: Request,
    service_id: str | None = Depends(get_service_id),
) -> Response:
    resolved_id = require_service_id(service_id)
    require_owned_row(request, resolved_id, alert_id, repo.get_alert_by_id)
    _require_admin_mutation(request)
    res = repo.delete_alert(alert_id, resolved_id)
    sync_admin_state(res.get("service_id") or resolved_id)
    _reload_scheduler_best_effort()
    return Response(status_code=204)


def _run_test_alert_webhook(
    alert_id: str,
    sid: str,
    body: AlertTestWebhookRequest | None,
) -> AlertTestWebhookResponse:
    import importlib

    metadata_jobs: Any = importlib.import_module("backend.cron.jobs.metadata")
    _post_alert_webhook = metadata_jobs._post_alert_webhook
    _post_pagerduty_notification = metadata_jobs._post_pagerduty_notification
    _post_slack_notification = metadata_jobs._post_slack_notification

    existing = repo.get_alert_by_id(alert_id, sid)
    if not existing and not (body and body.webhook_url):
        raise HTTPException(status_code=404, detail=not_found("alert_not_found"))

    targets: list[tuple[str, str]] = []
    if body and body.webhook_url is not None:
        targets.append((body.channel_type, validate_webhook_url(body.webhook_url)))
    elif existing:
        if existing.get("webhook_url"):
            targets.append(("webhook", validate_webhook_url(str(existing["webhook_url"]))))
        for ch in existing.get("channels") or []:
            ch_url = ch.get("url") if isinstance(ch, dict) else getattr(ch, "url", None)
            ch_type = (ch.get("type") if isinstance(ch, dict) else getattr(ch, "type", "webhook")) or "webhook"
            if ch_url:
                targets.append((str(ch_type), validate_webhook_url(str(ch_url))))

    if not targets:
        raise HTTPException(
            status_code=400,
            detail={
                "error": "no_webhook_configured",
                "message": "No webhook or notification channel URL configured for this alert.",
            },
        )

    if body and body.dry_run:
        dry_resp: AlertTestWebhookResponse = AlertTestWebhookResponse.with_telemetry(
            data=AlertTestWebhookData(
                alert_id=alert_id,
                service_id=sid,
                status="validated",
                targets_tested=len(targets),
                channel_type=targets[0][0],
                detail="Webhook URL validation succeeded.",
            )
        )
        return dry_resp

    alert_name = str(existing.get("name", alert_id)) if existing else alert_id
    metric = str(existing.get("metric", "requests")) if existing else "requests"
    operator = str(existing.get("operator", ">")) if existing else ">"
    threshold = float(existing.get("threshold") or 0.0) if existing else 0.0

    for ch_type, target_url in targets:
        if ch_type == "slack":
            _post_slack_notification(
                target_url,
                {
                    "text": f"🔔 Test alert notification: *{alert_name}* on service `{sid}` ({metric} {operator} {threshold})"
                },
            )
        elif ch_type == "pagerduty":
            _post_pagerduty_notification(
                target_url,
                alert_name=alert_name,
                metric=metric,
                msg_val=f"{operator} {threshold} (test)",
                service_name=sid,
            )
        else:
            _post_alert_webhook(
                target_url,
                {
                    "event": "test_alert",
                    "alert_id": alert_id,
                    "alert_name": alert_name,
                    "service_id": sid,
                    "metric": metric,
                    "operator": operator,
                    "threshold": threshold,
                    "triggered_at": datetime.now(UTC).isoformat(),
                },
            )

    sent_resp: AlertTestWebhookResponse = AlertTestWebhookResponse.with_telemetry(
        data=AlertTestWebhookData(
            alert_id=alert_id,
            service_id=sid,
            status="sent",
            targets_tested=len(targets),
            channel_type=targets[0][0],
            detail=f"Dispatched test notification to {len(targets)} target(s).",
        )
    )
    return sent_resp


@alerts_router.post("/{alert_id}/test", response_model=AlertTestWebhookResponse)
def test_alert_webhook(
    alert_id: str,
    request: Request,
    body: AlertTestWebhookRequest | None = Body(default=None),
    service_id: str | None = Depends(get_service_id),
) -> AlertTestWebhookResponse:
    sid = (body.service_id if body and body.service_id else None) or service_id
    sid = require_service_id(sid)
    require_service_in_scope(request, sid)
    _require_admin_mutation(request)
    return _run_test_alert_webhook(alert_id, sid, body)


@alerts_router.post("/{service_id}/{alert_id}/test", response_model=AlertTestWebhookResponse)
def test_alert_webhook_by_service(
    service_id: str,
    alert_id: str,
    request: Request,
    body: AlertTestWebhookRequest | None = Body(default=None),
) -> AlertTestWebhookResponse:
    require_service_in_scope(request, service_id)
    _require_admin_mutation(request)
    return _run_test_alert_webhook(alert_id, service_id, body)


views_router = APIRouter(prefix="/api/views", tags=["views"], responses=DEFAULT_ERROR_RESPONSES)


@views_router.get(
    "/{service_id}",
    response_model=list[SavedViewRecord],
    response_model_exclude_unset=True,
)
def list_views(
    service_id: str,
    request: Request,
    limit: int = Query(default=500, ge=1, le=2000, description="Max saved views to return."),
) -> Response:
    """Security: analyst can only list views for services in their scope."""
    require_service_in_scope(request, service_id)
    rows = repo.get_views(service_id)[:limit]
    records = [SavedViewRecord(**r) if isinstance(r, dict) else r for r in rows]
    analyst_session = getattr(getattr(request, "state", None), "analyst_session", None)
    if mask_ips_for(analyst_session):
        records = filter_saved_views_for_pii(records, {"mask_ips": True})
    return cached_json_response(
        request,
        records,
        cache_control=METADATA_CACHE_CONTROL,
        surrogate_control=METADATA_SURROGATE_CONTROL,
        surrogate_key=f"fla-views-{service_id}",
        exclude_unset=True,
    )


@views_router.post("/", status_code=201, response_model=ViewSaveResponse)
def create_view(view: SavedView, request: Request) -> ViewSaveResponse:
    """Create a saved view for a service (restricted to administrators)."""
    require_service_in_scope(request, view.service_id)
    require_admin(request)
    res = repo.save_view(view)
    sync_admin_state(view.service_id)
    if isinstance(res, ViewSaveResponse):
        return res
    return ViewSaveResponse(**res)


@views_router.delete("/{view_id}", status_code=204)
def delete_view(view_id: str, request: Request, service_id: str | None = Depends(get_service_id)) -> Response:
    resolved_id = require_service_id(service_id)
    require_owned_row(request, resolved_id, view_id, repo.get_view_by_id)
    require_admin(request)
    res = repo.delete_view(view_id, resolved_id)
    sync_admin_state(res.get("service_id") or resolved_id)
    return Response(status_code=204)
