"""Multi-window SLO burn-rate alert evaluation over pre-aggregated ClickHouse MVs."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from backend.high_scale._common import visible_rollup_publication_fence_sql
from backend.utils.date_utils import ensure_utc, parse_iso_utc

logger = logging.getLogger(__name__)


def _extract_metrics_row(row: Any) -> tuple[int, float, int, float, int, float, int, float] | None:
    if isinstance(row, dict):
        return (
            int(row.get("req_5m") or 0),
            float(row.get("err_rate_5m") or 0.0),
            int(row.get("req_30m") or 0),
            float(row.get("err_rate_30m") or 0.0),
            int(row.get("req_1h") or 0),
            float(row.get("err_rate_1h") or 0.0),
            int(row.get("req_6h") or 0),
            float(row.get("err_rate_6h") or 0.0),
        )
    if isinstance(row, (list, tuple)):
        if len(row) == 8:
            return (
                int(row[0] or 0),
                float(row[1] or 0.0),
                int(row[2] or 0),
                float(row[3] or 0.0),
                int(row[4] or 0),
                float(row[5] or 0.0),
                int(row[6] or 0),
                float(row[7] or 0.0),
            )
        if len(row) >= 6:
            # Backwards-compatible tuple shape `(err_5m, err_30m, err_1h, err_6h, fast, slow)`
            err_5m, err_30m, err_1h, err_6h, is_fast, is_slow = row[:6]
            if not (is_fast or is_slow):
                return None
            min_ok = 10**9
            return (
                min_ok,
                float(err_5m or 0.0),
                min_ok,
                float(err_30m or 0.0),
                min_ok,
                float(err_1h or 0.0),
                min_ok,
                float(err_6h or 0.0),
            )
    return None


def evaluate_slo_burn_alert(
    service_id: str,
    alert: dict[str, Any] | Any,
    ch_client: Any,
    src_name: str,
) -> tuple[bool, str | None, dict[str, Any] | None, str | None]:
    """Evaluate a multi-window SLO burn-rate alert against ``slo_burn_5m`` and ``slo_burn_hourly``."""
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

    query_5m = """
    SELECT
        sumIf(total_requests, window_start >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE)) AS req_5m,
        if(req_5m > 0, sumIf(error_requests, window_start >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE)) / req_5m, 0.0) AS err_rate_5m,
        sum(total_requests) AS req_30m,
        if(req_30m > 0, sum(error_requests) / req_30m, 0.0) AS err_rate_30m
    FROM slo_burn_5m
    WHERE service_id = {service_id:String}
      AND window_start >= toStartOfFiveMinutes(now() - INTERVAL 30 MINUTE)
      AND """ + visible_rollup_publication_fence_sql("request")
    query_hourly = """
    SELECT
        sumIf(total_requests, window_start >= toStartOfHour(now() - INTERVAL 1 HOUR)) AS req_1h,
        if(req_1h > 0, sumIf(error_requests, window_start >= toStartOfHour(now() - INTERVAL 1 HOUR)) / req_1h, 0.0) AS err_rate_1h,
        sum(total_requests) AS req_6h,
        if(req_6h > 0, sum(error_requests) / req_6h, 0.0) AS err_rate_6h
    FROM slo_burn_hourly
    WHERE service_id = {service_id:String}
      AND window_start >= toStartOfHour(now() - INTERVAL 6 HOUR)
      AND """ + visible_rollup_publication_fence_sql("request")

    params = {"service_id": service_id}
    try:
        rows_5m = ch_client.execute(query_5m, params)
    except Exception as exc:
        logger.error("Error querying slo_burn_5m for %s: %s", service_id, exc)
        return False, None, None, None

    if not rows_5m:
        return False, None, None, None

    first = rows_5m[0]
    if isinstance(first, (list, tuple)) and len(first) == 6:
        extracted = _extract_metrics_row(first)
        if extracted is None:
            return False, None, None, None
        req_5m, err_5m, req_30m, err_30m, req_1h, err_1h, req_6h, err_6h = extracted
    else:
        try:
            rows_hourly = ch_client.execute(query_hourly, params)
        except Exception as exc:
            logger.error("Error querying slo_burn_hourly for %s: %s", service_id, exc)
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
        req_5m = int(r5.get("req_5m") or 0)
        err_5m = float(r5.get("err_rate_5m") or 0.0)
        req_30m = int(r5.get("req_30m") or 0)
        err_30m = float(r5.get("err_rate_30m") or 0.0)
        req_1h = int(rh.get("req_1h") or 0)
        err_1h = float(rh.get("err_rate_1h") or 0.0)
        req_6h = int(rh.get("req_6h") or 0)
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
