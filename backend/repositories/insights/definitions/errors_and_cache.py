from __future__ import annotations

from backend.core.cache_state import ratio_value
from backend.repositories.insights import InsightCategory, InsightDefinition
from backend.repositories.insights.definitions.sql_coalesced import (
    _city_filters,
    _error_rate_spike_item,
    _item,
    _reg,
    _url_rate_regression_processor,
)
from backend.utils.countries import format_city_label


def error_spikes_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _error_rate_spike_item(row[0] or "(empty)", row[1], row[2], row[3], row[4], "% 5xx", {"url": row[0]})


_reg(
    id="error_spikes",
    category=InsightCategory.origin,
    title="Error Spikes",
    description="URLs with abnormally elevated 5xx error rates in the window vs. baseline",
    required_fields=["url", "status", "timestamp"],
    row_processor=error_spikes_processor,
)


def city_error_spikes_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _error_rate_spike_item(
        format_city_label(row[1], row[3], row[2]), row[4], row[5], row[6], row[7], "% error", _city_filters(row)
    )


_reg(
    id="city_error_spikes",
    category=InsightCategory.origin,
    title="City Error Spikes",
    description="Cities with abnormally high error rates in the window vs. baseline",
    required_fields=["city", "status", "timestamp"],
    row_processor=city_error_spikes_processor,
)


def cache_collapse_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _url_rate_regression_processor(
        row, "% HIT", is_critical=bool((row[1] or 0) <= 0.10 and (row[2] or 0) >= 0.60)
    )


_reg(
    id="cache_collapse",
    category=InsightCategory.edge,
    title="Cache Efficiency Collapse",
    description="URLs whose cacheable hit ratio (HIT/(HIT+MISS)) dropped sharply vs. their baseline",
    required_fields=["url", "cache", "timestamp"],
    row_processor=cache_collapse_processor,
)


def cacheability_regression_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _url_rate_regression_processor(
        row, "% PASS", is_critical=bool((row[1] or 0) >= 0.80 and (row[2] or 0) <= 0.10)
    )


_reg(
    id="cacheability_regression",
    category=InsightCategory.edge,
    title="Cacheability Regression",
    description="URLs that flipped from cacheable to mostly PASS (uncacheable) vs. their baseline",
    required_fields=["url", "cache", "timestamp"],
    row_processor=cacheability_regression_processor,
)


def cache_ttl_mismatch_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        str(row[0] or "(unknown)"),
        float(row[2]),
        None,
        "avg hits",
        {
            "avg_ttl_s": float(row[1]),
            "avg_hits": float(row[2]),
            "avg_age_s": float(row[3]),
            "samples": row[4],
            "filters": {"url": row[0]},
        },
        "warning",
    )


_reg(
    id="cache_ttl_mismatch",
    category=InsightCategory.edge,
    title="Cache TTL Inefficiency",
    description="URLs with high TTL but very low hit counts, potentially wasting cache space",
    required_fields=["ttl", "hits", "age", "timestamp"],
    row_processor=cache_ttl_mismatch_processor,
)


def origin_error_rate_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    status, w_cnt, w_total, _b_total, w_5xx, _b_5xx = row
    return _item(
        f"HTTP {status}",
        round(w_cnt * 100.0 / w_total, 1),
        None,
        "%",
        {"filters": {"ost": status}},
        "critical" if (w_5xx * 100.0 / w_total) > 5 else "warning",
    )


_reg(
    id="origin_error_rate",
    category=InsightCategory.origin,
    title="Origin Error Rate",
    description="Significant increase in 5xx errors returned by the origin server",
    required_fields=["ost", "timestamp"],
    row_processor=origin_error_rate_processor,
)


def origin_retries_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        row[0] or "(unknown)",
        float(row[2]),
        None,
        "avg retries",
        {"max_retries": int(row[3]), "filters": {"url": row[0]}},
        "warning",
    )


_reg(
    id="origin_retries",
    category=InsightCategory.origin,
    title="Origin Retries Elevated",
    description="URLs experiencing frequent retries when fetching from origin, indicating backend instability",
    required_fields=["oretries", "timestamp"],
    row_processor=origin_retries_processor,
)


def origin_ip_failure_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        row[0],
        float(row[2]),
        round(float(row[3]), 1),
        "% errors",
        {"requests": row[1], "filters": {"oip": row[0]}},
        "critical" if float(row[2]) > 20 else "warning",
    )


_reg(
    id="origin_ip_failure",
    category=InsightCategory.origin,
    title="Specific Origin IP Failing",
    description="One or more origin IP addresses are returning significantly more errors than their peers",
    required_fields=["oip", "ost", "timestamp"],
    row_processor=origin_ip_failure_processor,
)


def cache_hit_cliff_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    w_hits, w_cacheable, b_hits, b_cacheable = row
    w_rate, b_rate = (
        round(ratio_value(w_hits, w_cacheable, scale=100.0) or 0.0, 1),
        round(ratio_value(b_hits, b_cacheable, scale=100.0) or 0.0, 1),
    )
    return _item(
        "Service-wide cache HIT ratio",
        w_rate,
        b_rate,
        "% HIT",
        {
            "window_cacheable": int(w_cacheable or 0),
            "baseline_cacheable": int(b_cacheable or 0),
            "drop_pts": round(b_rate - w_rate, 1),
        },
        "critical" if (b_rate - w_rate) >= 30 else "warning",
    )


_reg(
    id="cache_hit_cliff",
    category=InsightCategory.edge,
    title="Cache HIT-Ratio Cliff",
    description="The whole service's edge cache HIT ratio (HIT/(HIT+MISS)) fell off a cliff vs. baseline — a purge storm, TTL change, or origin Cache-Control regression",
    required_fields=["cache", "timestamp"],
    row_processor=cache_hit_cliff_processor,
)


def vary_fragmentation_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    url = str(row[0] or "(unknown)")
    vary = str(row[1] or "")
    total, hits, cacheable = int(row[2] or 0), int(row[3] or 0), int(row[4] or 0)
    hit_pct = round(ratio_value(hits, cacheable, scale=100.0) or 0.0, 1)
    severity = "critical" if vary.strip() == "*" or (cacheable > 0 and hit_pct < 20.0) else "warning"
    return _item(
        url,
        hit_pct,
        None,
        "% HIT",
        {
            "vary": vary,
            "requests": total,
            "hits": hits,
            "cacheable": cacheable,
            "filters": {"url": url, "resp_vary": vary},
        },
        severity,
    )


_reg(
    id="vary_fragmentation",
    category=InsightCategory.edge,
    title="Vary Cache Fragmentation",
    description="URLs returning high-cardinality Vary headers (Cookie, User-Agent, or *) that fragment cache keys and reduce hit ratio",
    required_fields=["resp_vary", "url", "cache", "timestamp"],
    row_processor=vary_fragmentation_processor,
)


def fastly_error_spike_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    code = str(row[0] or "(unknown)")
    w_cnt = int(row[1] or 0)
    b_cnt = int(row[2] or 0)
    w_hrs = float(context.get("window_hours") or 24.0)
    b_hrs = float(context.get("baseline_hours") or 168.0)
    b_scaled = round(b_cnt / max(b_hrs, 1.0) * w_hrs, 1) if b_cnt > 0 else 0.0
    severity = "critical" if w_cnt >= 50 or (b_cnt == 0 and w_cnt >= 20) else "warning"
    return _item(
        code,
        w_cnt,
        b_scaled,
        "errors",
        {
            "baseline_errors": b_cnt,
            "filters": {"fastly_error": code},
        },
        severity,
    )


_reg(
    id="fastly_error_spike",
    category=InsightCategory.origin,
    title="Fastly Error Code Spikes",
    description="Non-empty Fastly VCL error codes (fastly.error) spiking in the current window vs. baseline",
    required_fields=["fastly_error", "timestamp"],
    row_processor=fastly_error_spike_processor,
)
