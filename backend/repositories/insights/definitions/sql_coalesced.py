from __future__ import annotations

import re
from typing import Any

from backend.core.share_db import mask_ip
from backend.repositories.insights import InsightDefinition, registry


def _reg(**kwargs: Any) -> None:
    registry.register(InsightDefinition(**kwargs))


NEW_PROBES = [
    "admin",
    ".env",
    ".git",
    "wp-",
    "phpmyadmin",
    "config",
    "backup",
    "shell",
    "passwd",
    "xmlrpc",
    "actuator",
    "console",
    "cgi-bin",
    ".php",
    ".asp",
    "../../",
    "swagger",
    "api-docs",
    "graphql",
    "debug",
]

_COMPRESSIBLE_EXTS = [".js", ".css", ".html", ".json", ".svg", ".xml", ".txt"]
COMPRESSIBLE_REGEX: str = "|".join(re.escape(e) for e in _COMPRESSIBLE_EXTS)


def _mask_ip_if_needed(ip: Any, context: dict) -> Any:
    return mask_ip(ip) if (context.get("mask_ips") and ip) else ip


def _fmt_asn_label(asn: Any, context: dict) -> str:
    names_map = context.get("asn_names", {})
    return f"AS{asn} ({names_map[asn]})" if asn in names_map else f"AS{asn}"


def _fmt_metro_label(metro: Any, context: dict) -> str:
    return context.get("cbsa_map", {}).get(str(metro)) or f"CBSA {metro}"


def _scale_baseline(val: Any, context: dict) -> float:
    return float(val) / max(context["baseline_hours"], 1) * context["window_hours"]


def _item(
    label: Any,
    current_val: Any,
    baseline_val: Any,
    unit: str,
    meta: dict[str, Any],
    severity: str,
    *,
    baseline_label: str | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "label": label,
        "current_val": current_val,
        "baseline_val": baseline_val,
        "unit": unit,
        "meta": meta,
        "severity": severity,
    }
    if baseline_label is not None:
        out["baseline_label"] = baseline_label
    return out


def _p95_latency_item(
    label: str, w_p95: Any, b_p95: Any, reqs: Any, filters: dict[str, Any], *, reqs_key: str = "window_requests"
) -> dict[str, Any]:
    w_f, b_f = float(w_p95 or 0), float(b_p95 or 0)
    return _item(
        label,
        w_f,
        b_f,
        "ms (P95)",
        {"regression_ratio": float(w_p95 / b_p95) if b_p95 else 0, reqs_key: reqs, "filters": filters},
        "critical" if w_f >= 5000 else "warning",
    )


def _traffic_share_rates(w_cnt: Any, w_total: Any, b_cnt: Any, b_total: Any) -> tuple[float, float]:
    return (float(w_cnt * 100.0 / w_total) if w_total else 0.0), (float(b_cnt * 100.0 / b_total) if b_total else 0.0)


def _error_rate_spike_item(
    label: str, w_rate: Any, b_rate: Any, w_errors: Any, w_total: Any, unit: str, filters: dict[str, Any]
) -> dict[str, Any]:
    return _item(
        label,
        float(w_rate or 0) * 100,
        float(b_rate or 0) * 100,
        unit,
        {"requests": w_total, "errors": w_errors, "filters": filters},
        "critical" if (w_rate or 0) >= 0.5 else "warning",
    )


def _monoculture_processor(row: tuple, filter_key: str) -> dict:
    val, w_cnt, b_cnt, b_total, w_total = row
    w_rate, b_rate = _traffic_share_rates(w_cnt, w_total, b_cnt, b_total)
    return _item(
        val or "(empty)",
        w_rate,
        b_rate,
        "% of traffic",
        {"requests": w_cnt, "filters": {filter_key: val}},
        "critical" if w_rate >= 50 else "warning",
    )


def _url_rate_regression_processor(row: tuple, unit: str, *, is_critical: bool) -> dict:
    return _item(
        row[0] or "(empty)",
        float(row[1] or 0) * 100,
        float(row[2] or 0) * 100,
        unit,
        {"window_requests": row[3], "baseline_requests": row[4], "filters": {"url": row[0]}},
        "critical" if is_critical else "warning",
    )


def _ip_max_vs_p95_processor(
    row: tuple, context: dict, *, unit: str, max_key: str, avg_key: str, crit_thresh: int
) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    max_val, avg_val, b_p95 = int(row[1] or 0), int(row[2] or 0), int(row[4] or 0)
    return _item(
        ip or "(unknown)",
        max_val,
        b_p95,
        unit,
        {max_key: max_val, avg_key: avg_val, "requests": row[3], "p95_baseline": b_p95, "filters": {"ip": ip}},
        "critical" if (row[1] or 0) > crit_thresh else "warning",
        baseline_label="P95 baseline",
    )


def _city_filters(row: tuple) -> dict:
    return {"city": row[1], "region": row[2] if row[2] else None, "country": row[3]}


def _zero_baseline_count_item(label: str, count: int, meta: dict, warn_threshold: int) -> dict:
    return _item(label, count, 0, "requests", meta, "warning" if count >= warn_threshold else "info")
