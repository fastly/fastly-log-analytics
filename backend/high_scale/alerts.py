"""Multi-window SLO burn-rate alert evaluation over ClickHouse request aggregates."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from backend.core.clickhouse.constants import request_aggregates_read_table
from backend.high_scale._common import visible_publication_fence_sql
from backend.utils.date_utils import ensure_utc, parse_iso_utc

logger = logging.getLogger(__name__)


def evaluate_slo_burn_alert(
    service_id: str,
    alert: dict[str, Any] | Any,
    ch_client: Any,
    src_name: str,
) -> tuple[bool, str | None, dict[str, Any] | None, str | None]:
    """Evaluate a multi-window SLO burn-rate alert against the active request aggregates table."""
    raw_alert = alert.model_dump() if hasattr(alert, "model_dump") else dict(alert)
    now_utc = datetime.now(UTC)
    if raw_alert.get("last_triggered_at"):
        try:
            last = parse_iso_utc(str(raw_alert["last_triggered_at"])) or datetime.fromtimestamp(0, tz=UTC)
            last = ensure_utc(last)
            if now_utc - last < timedelta(hours=1):
                return False, None, None, None
        except ValueError:
            pass

    config = raw_alert.get("config") or raw_alert

    objective = max(0.0, min(0.999999, float(config.get("slo_objective", 0.999))))
    min_requests = max(1, int(config.get("min_requests", 100)))
    error_budget = 1.0 - objective

    # Google SRE multi-window burn-rate pairs: 14.4x (2% budget in 1h) and 6x (5% budget in 6h)
    fast_burn_threshold = 14.4 * error_budget
    slow_burn_threshold = 6.0 * error_budget

    w = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
    agg_table = request_aggregates_read_table()
    fence = visible_publication_fence_sql("request_aggregate", client=ch_client, service_id=service_id)
    query_5m = f"""
    SELECT
        sumIf({w}, bucket_start >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE)) AS req_5m,
        if(req_5m > 0, sumIf({w}, bucket_start >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE) AND toInt32OrZero(value) >= 500) / req_5m, 0.0) AS err_rate_5m,
        sum({w}) AS req_30m,
        if(req_30m > 0, sumIf({w}, toInt32OrZero(value) >= 500) / req_30m, 0.0) AS err_rate_30m
    FROM {agg_table}
    WHERE service_id = {{service_id:String}}
      AND dimension = 'status'
      AND bucket_start >= toStartOfFiveMinutes(now() - INTERVAL 30 MINUTE)
      AND {fence}"""
    query_hourly = f"""
    SELECT
        sumIf({w}, bucket_start >= toStartOfHour(now() - INTERVAL 1 HOUR)) AS req_1h,
        if(req_1h > 0, sumIf({w}, bucket_start >= toStartOfHour(now() - INTERVAL 1 HOUR) AND toInt32OrZero(value) >= 500) / req_1h, 0.0) AS err_rate_1h,
        sum({w}) AS req_6h,
        if(req_6h > 0, sumIf({w}, toInt32OrZero(value) >= 500) / req_6h, 0.0) AS err_rate_6h
    FROM {agg_table}
    WHERE service_id = {{service_id:String}}
      AND dimension = 'status'
      AND bucket_start >= toStartOfHour(now() - INTERVAL 6 HOUR)
      AND {fence}"""

    params = {"service_id": service_id}
    try:
        rows_5m = ch_client.execute(query_5m, params)
    except Exception as exc:
        logger.error("Error querying %s (5m window) for %s: %s", agg_table, service_id, exc)
        return False, None, None, None

    if not rows_5m:
        return False, None, None, None

    first = rows_5m[0]
    if not isinstance(first, dict) and len(first) != 4:
        logger.error("Unexpected %s (5m window) row shape for %s", agg_table, service_id)
        return False, None, None, None
    try:
        rows_hourly = ch_client.execute(query_hourly, params)
    except Exception as exc:
        logger.error("Error querying %s (hourly window) for %s: %s", agg_table, service_id, exc)
        return False, None, None, None
    if not rows_hourly:
        return False, None, None, None
    r5 = (
        first
        if isinstance(first, dict)
        else {
            "req_5m": first[0],
            "err_rate_5m": first[1],
            "req_30m": first[2],
            "err_rate_30m": first[3],
        }
    )
    rh_raw = rows_hourly[0]
    if not isinstance(rh_raw, dict) and len(rh_raw) != 4:
        logger.error("Unexpected %s (hourly window) row shape for %s", agg_table, service_id)
        return False, None, None, None
    rh = (
        rh_raw
        if isinstance(rh_raw, dict)
        else {
            "req_1h": rh_raw[0],
            "err_rate_1h": rh_raw[1],
            "req_6h": rh_raw[2],
            "err_rate_6h": rh_raw[3],
        }
    )
    req_5m = float(r5.get("req_5m") or 0.0)
    err_5m = float(r5.get("err_rate_5m") or 0.0)
    req_30m = float(r5.get("req_30m") or 0.0)
    err_30m = float(r5.get("err_rate_30m") or 0.0)
    req_1h = float(rh.get("req_1h") or 0.0)
    err_1h = float(rh.get("err_rate_1h") or 0.0)
    req_6h = float(rh.get("req_6h") or 0.0)
    err_6h = float(rh.get("err_rate_6h") or 0.0)

    is_fast_burn = (
        req_5m >= min_requests
        and req_1h >= min_requests
        and err_1h >= fast_burn_threshold
        and err_5m >= fast_burn_threshold
    )
    is_slow_burn = (
        req_30m >= min_requests
        and req_6h >= min_requests
        and err_6h >= slow_burn_threshold
        and err_30m >= slow_burn_threshold
    )
    if not (is_fast_burn or is_slow_burn):
        return False, None, None, None

    max_ts_str = now_utc.isoformat()
    webhook_url = raw_alert.get("webhook_url")
    disp = str(src_name or raw_alert.get("name") or service_id)
    manage_link = f"https://manage.fastly.com/configure/services/{service_id}"
    if is_fast_burn:
        desc = (
            f"SLO Fast Burn Detected (14.4x)! 1h={err_1h:.4f}, 5m={err_5m:.4f} "
            f"(budget {error_budget:.4f}, thresh {fast_burn_threshold:.4f})"
        )
    else:
        desc = (
            f"SLO Slow Burn Detected (6.0x)! 6h={err_6h:.4f}, 30m={err_30m:.4f} "
            f"(budget {error_budget:.4f}, thresh {slow_burn_threshold:.4f})"
        )
    webhook_payload: dict[str, Any] = {
        "text": (
            f"*Fastly Log Analytics SLO Alert*\n"
            f"*Service:* {disp} ({manage_link})\n"
            f"*Alert:* {raw_alert.get('name', 'SLO Burn Alert')}\n"
            f"*Detail:* {desc}\n"
        )
    }

    return True, webhook_url, webhook_payload, max_ts_str
