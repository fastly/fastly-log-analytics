from __future__ import annotations

from backend.repositories.insights import InsightCategory, InsightDefinition
from backend.repositories.insights.definitions.sql_coalesced import (
    _city_filters,
    _fmt_asn_label,
    _item,
    _mask_ip_if_needed,
    _monoculture_processor,
    _reg,
    _scale_baseline,
    _traffic_share_rates,
    _zero_baseline_count_item,
)
from backend.utils.countries import format_city_label


def new_country_traffic_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _zero_baseline_count_item(format_city_label("", row[0]), row[1], {"filters": {"country": row[0]}}, 10)


_reg(
    id="new_country_traffic",
    category=InsightCategory.traffic,
    title="New Country Traffic",
    description="Countries that appeared in the window but had zero requests in the baseline",
    required_fields=["country", "timestamp"],
    row_processor=new_country_traffic_processor,
)


def city_surges_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        format_city_label(row[1], row[3], row[2]),
        row[4],
        _scale_baseline(row[5], context),
        "requests",
        {"spike_ratio": round(float(row[6]), 1), "filters": _city_filters(row)},
        "info" if float(row[6]) < 10 else "warning",
    )


_reg(
    id="city_surges",
    category=InsightCategory.traffic,
    title="City Traffic Surges",
    description="Cities experiencing a significant spike in traffic compared to their baseline",
    required_fields=["city", "timestamp"],
    row_processor=city_surges_processor,
)


def new_city_traffic_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _zero_baseline_count_item(
        format_city_label(row[1], row[3], row[2]), row[4], {"filters": _city_filters(row)}, 50
    )


_reg(
    id="new_city_traffic",
    category=InsightCategory.traffic,
    title="New City Traffic",
    description="Cities that recently started sending traffic after a period of zero activity",
    required_fields=["city", "timestamp"],
    row_processor=new_city_traffic_processor,
)


def ua_monoculture_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _monoculture_processor(row, "ua")


_reg(
    id="ua_monoculture",
    category=InsightCategory.traffic,
    title="User-Agent Monoculture",
    description="User-agents with an unusually high and spiking share of total traffic",
    required_fields=["ua", "timestamp"],
    row_processor=ua_monoculture_processor,
)


def asn_concentration_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    asn, w_cnt, b_cnt, b_total, w_total = row
    w_rate, b_rate = _traffic_share_rates(w_cnt, w_total, b_cnt, b_total)
    return _item(
        _fmt_asn_label(asn, context),
        w_rate,
        b_rate,
        "% of traffic",
        {"requests": w_cnt, "asn": asn, "filters": {"asn": asn}},
        "critical" if w_rate >= 50 else "warning",
    )


_reg(
    id="asn_concentration",
    category=InsightCategory.network,
    title="ASN Concentration",
    description="Traffic spiking from specific Autonomous Systems (ISPs/Data Centers)",
    required_fields=["asn", "timestamp"],
    row_processor=asn_concentration_processor,
)


def impossible_distance_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    sample_ip = _mask_ip_if_needed(row[6], context)
    meta = {
        "hits": row[1],
        "excess_km": round(float(row[2]), 0),
        "pop": row[5],
        "sample_ip": sample_ip,
        "client_lat": row[7],
        "client_lon": row[8],
        "pop_lat": row[9],
        "pop_lon": row[10],
        "tcp_rtt": row[11],
        "country": row[12],
        "city": row[13],
        "filters": {context.get("fp_col", "ja3"): row[0]},
    }
    return _item(
        row[0],
        round(float(row[3]), 0),
        round(float(row[4]), 0),
        "km",
        meta,
        "critical" if float(row[2]) > 5000 else "warning",
        baseline_label="max allowed",
    )


_reg(
    id="impossible_distance",
    category=InsightCategory.security,
    title="Impossible Distance / Spoofing",
    description="Traffic where the network latency (RTT) is physically too low for the reported client distance",
    required_fields=["pop", "lat", "lon", "tcp_rtt", "timestamp"],
    row_processor=impossible_distance_processor,
)


def referer_monoculture_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _monoculture_processor(row, "referer")


_reg(
    id="referer_monoculture",
    category=InsightCategory.traffic,
    title="Referer Monoculture",
    description="A single Referer driving an outsized, spiking share of total traffic — scraping, hotlinking, or a spoofed-referer flood",
    required_fields=["referer", "timestamp"],
    row_processor=referer_monoculture_processor,
)


def method_drift_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    method, w_cnt, b_cnt, w_total, b_total = row
    w_rate, b_rate = _traffic_share_rates(w_cnt, w_total, b_cnt, b_total)
    return _item(
        method or "(unknown)",
        w_rate,
        b_rate,
        "% of traffic",
        {"requests": w_cnt, "method": method, "filters": {"method": method}},
        "critical" if w_rate >= 25 else "warning",
    )


_reg(
    id="method_drift",
    category=InsightCategory.traffic,
    title="HTTP Method Drift",
    description="A write method (POST/PUT/DELETE/…) surging to an outsized share of traffic vs a read-dominated baseline — API abuse or form/credential floods",
    required_fields=["method", "timestamp"],
    row_processor=method_drift_processor,
)


def new_asn_traffic_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    asn, w_cnt, _b_cnt = row
    return _zero_baseline_count_item(
        label=_fmt_asn_label(asn, context),
        count=w_cnt,
        meta={"requests": w_cnt, "asn": asn, "filters": {"asn": asn}},
        warn_threshold=100,
    )


_reg(
    id="new_asn_traffic",
    category=InsightCategory.network,
    title="New ASN Traffic",
    description="An ASN (ISP/datacenter) with zero baseline presence now sending meaningful traffic — a new botnet source, proxy pool, or datacenter range",
    required_fields=["asn", "timestamp"],
    row_processor=new_asn_traffic_processor,
)


def asn_hosting_shift_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    asn, w_hosting, w_total, b_hosting, b_total = row
    w_ratio = round(float(w_hosting * 100.0 / w_total), 1) if w_total else 0.0
    b_ratio = round(float(b_hosting * 100.0 / b_total), 1) if b_total else 0.0
    return _item(
        _fmt_asn_label(asn, context),
        w_ratio,
        b_ratio,
        "% hosting",
        {"window_hosting": w_hosting, "window_total": w_total, "asn": asn, "filters": {"asn": asn}},
        "critical" if w_ratio >= 60 else "warning",
    )


_reg(
    id="asn_hosting_shift",
    category=InsightCategory.network,
    title="ASN Hosting Shift",
    description="An ASN's traffic composition shifting from consumer to datacenter/hosting — bot pools or scrapers spinning up on hosting infrastructure",
    required_fields=["asn", "p_type", "timestamp"],
    row_processor=asn_hosting_shift_processor,
)


def connection_type_mix_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    c_type, c_speed, w_cnt, b_cnt, w_total, b_total = row
    w_rate, b_rate = _traffic_share_rates(w_cnt, w_total, b_cnt, b_total)
    return _item(
        f"{c_type or '?'} / {c_speed or '?'}",
        w_rate,
        b_rate,
        "% of typed traffic",
        {"requests": w_cnt, "c_type": c_type, "c_speed": c_speed, "filters": {"c_type": c_type, "c_speed": c_speed}},
        "warning",
    )


_reg(
    id="connection_type_mix",
    category=InsightCategory.network,
    title="Connection-Type Mix Shift",
    description="A client connection type/speed combo (e.g. cellular, datacenter) surging to an outsized share of traffic vs. baseline — a bot pool or routing shift",
    required_fields=["c_type", "c_speed", "timestamp"],
    row_processor=connection_type_mix_processor,
)
