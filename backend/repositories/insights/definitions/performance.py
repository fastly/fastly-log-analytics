from __future__ import annotations

from backend.repositories.insights import InsightCategory, InsightDefinition
from backend.repositories.insights.definitions.sql_coalesced import (
    _city_filters,
    _fmt_asn_label,
    _fmt_metro_label,
    _item,
    _p95_latency_item,
    _reg,
    _url_rate_regression_processor,
)
from backend.utils.countries import format_city_label


def city_latency_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _p95_latency_item(
        format_city_label(row[1], row[3], row[2]), row[4], row[5], row[6], _city_filters(row), reqs_key="requests"
    )


_reg(
    id="city_latency_regressions",
    category=InsightCategory.edge,
    title="City Latency Regressions",
    description="Cities experiencing significant increases in P95 latency",
    required_fields=["city", "elapsed", "timestamp"],
    row_processor=city_latency_processor,
)


def asn_metro_performance_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    asn, w_f, b_f = row[0], float(row[2] or 0), float(row[3] or 0)
    return _item(
        f"{_fmt_asn_label(asn, context)} in {_fmt_metro_label(row[1], context)}",
        w_f,
        b_f,
        "ms RTT",
        {
            "regression_ratio": float(row[2] / row[3]) if row[3] else 0,
            "requests": row[4],
            "filters": {"asn": asn, "country": "US"},
        },
        "critical" if w_f >= b_f + 100 else "warning",
    )


_reg(
    id="asn_metro_performance",
    category=InsightCategory.network,
    title="ASN/Metro Performance Regressions",
    description="Specific ISP/Metro combinations showing significantly higher network latency than baseline",
    required_fields=["asn", "metro", "tcp_rtt", "country", "timestamp"],
    row_processor=asn_metro_performance_processor,
)


def latency_regression_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _p95_latency_item(row[0] or "(empty)", row[1], row[2], row[3], {"url": row[0]})


_reg(
    id="latency_regression",
    category=InsightCategory.edge,
    title="Latency Regression",
    description="Endpoints showing significantly slower P95 response times than baseline",
    required_fields=["url", "elapsed", "timestamp"],
    row_processor=latency_regression_processor,
)


def tail_latency_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    p99, p50, ratio = float(row[1]), float(row[2]), float(row[3])
    return _item(
        row[0] or "(empty)",
        p99,
        p50,
        "ms (P99 vs P50)",
        {"p99_ms": p99, "p50_ms": p50, "ratio": ratio, "requests": row[4], "filters": {"url": row[0]}},
        "critical" if ratio > 10 else "warning",
        baseline_label="P50",
    )


_reg(
    id="tail_latency",
    category=InsightCategory.edge,
    title="Tail Latency Anomaly",
    description="Endpoints where P99 latency is more than 5× higher than P50, indicating major outliers",
    required_fields=["url", "elapsed", "timestamp"],
    row_processor=tail_latency_processor,
)


def region_latency_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    item = _p95_latency_item(row[0] or "(unknown)", row[1], row[2], row[3], {"server_region": row[0]})
    if row[5] is not None:
        item["meta"]["ottfb_p95_ms"] = float(row[5])
    return item


_reg(
    id="region_latency",
    category=InsightCategory.network,
    title="Regional Latency Degradation",
    description="Geographic regions showing a significant increase in P95 latency compared to baseline",
    required_fields=["server_region", "elapsed", "timestamp"],
    row_processor=region_latency_processor,
)


def image_optimization_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    url, req_count, total_bytes, avg_kb, mob_ratio = row
    severity = (
        "critical"
        if total_bytes > 1024 * 1024 * 10 or avg_kb > 1024
        else ("warning" if total_bytes > 1024 * 1024 * 2 or (mob_ratio and mob_ratio > 0.5) else "info")
    )
    return _item(
        url,
        avg_kb,
        None,
        "KB avg",
        {
            "requests": req_count,
            "total_mb": round(total_bytes / (1024 * 1024), 2),
            "mobile_ratio": round(float(mob_ratio), 2) if mob_ratio is not None else 0,
            "filters": {"url": url},
        },
        severity,
    )


_reg(
    id="image_optimization_opportunities",
    category=InsightCategory.edge,
    title="Image Optimization Opportunities",
    description="Large images being served without modern compression (WebP/AVIF), especially to mobile users",
    required_fields=["url", "resp_bytes", "status", "timestamp", "ua"],
    row_processor=image_optimization_processor,
)


def origin_latency_spike_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    url, p95_ms, _w_p95, b_p95, requests = row
    return _item(
        url or "(unknown)",
        float(p95_ms),
        round(b_p95, 1),
        "ms P95",
        {"requests": requests, "filters": {"url": url}},
        "critical" if float(p95_ms) > b_p95 * 5 else "warning",
    )


_reg(
    id="origin_latency_spike",
    category=InsightCategory.origin,
    title="Origin Latency Spike",
    description="Sudden and significant increase in P95 response time from the origin server",
    required_fields=["ottfb", "timestamp"],
    row_processor=origin_latency_spike_processor,
)


def shield_path_degradation_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    edge_pop, shield_pop, cur_p50, base_p50, reqs = row
    ratio = cur_p50 / base_p50 if base_p50 else 0
    return _item(
        f"{edge_pop} → {shield_pop}",
        float(cur_p50),
        float(base_p50),
        "ms P50",
        {"ratio": float(ratio), "requests": reqs},
        "critical" if ratio >= 3.0 else "warning",
    )


_reg(
    id="shield_path_degradation",
    category=InsightCategory.origin,
    title="Shield Path Degradation",
    description="Increased latency on the network path between edge POPs and shield POPs",
    required_fields=["rid", "prid", "edge", "pop", "ottfb", "timestamp"],
    row_processor=shield_path_degradation_processor,
)


def network_asn_health_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    asn, w_ploss, b_ploss = row[0], float(row[1] or 0), float(row[2] or 0)
    w_jitter, b_jitter, w_retrans, b_retrans, w_total = (
        float(row[3] or 0),
        float(row[4] or 0),
        float(row[5] or 0),
        float(row[6] or 0),
        int(row[7] or 0),
    )
    meta = {
        "window_packet_loss_pct": round(w_ploss * 100, 2),
        "baseline_packet_loss_pct": round(b_ploss * 100, 2),
        "window_jitter_ms": round(w_jitter / 1000.0, 1),
        "baseline_jitter_ms": round(b_jitter / 1000.0, 1),
        "window_retrans_avg": round(w_retrans, 2),
        "baseline_retrans_avg": round(b_retrans, 2),
        "requests": w_total,
        "asn": asn,
        "filters": {"asn": asn},
    }
    return _item(
        _fmt_asn_label(asn, context),
        round(w_ploss * 100, 2),
        round(b_ploss * 100, 2),
        "% packet loss",
        meta,
        "critical" if w_ploss >= 0.05 else "warning",
    )


_reg(
    id="network_asn_health",
    category=InsightCategory.network,
    title="Network Path (ASN) Health",
    description="ASNs experiencing elevated packet loss, jitter, or TCP retransmissions vs. their baseline",
    required_fields=["asn", "ploss", "rtt_var", "retrans"],
    row_processor=network_asn_health_processor,
)


def metro_delivery_degradation_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    metro = row[0]
    w_mbps, b_mbps = round(float(row[1] or 0) * 8 / 1e6, 1), round(float(row[2] or 0) * 8 / 1e6, 1)
    return _item(
        _fmt_metro_label(metro, context),
        w_mbps,
        b_mbps,
        "Mbps (median)",
        {"window_requests": row[3], "window_mbps": w_mbps, "baseline_mbps": b_mbps, "filters": {"metro": metro}},
        "critical" if b_mbps > 0 and w_mbps <= b_mbps * 0.25 else "warning",
    )


_reg(
    id="metro_delivery_degradation",
    category=InsightCategory.network,
    title="Metro Delivery-Rate Degradation",
    description="US metro areas whose median TCP delivery rate (throughput) collapsed vs. baseline — regional last-mile or peering degradation",
    required_fields=["metro", "delivery_rate", "timestamp"],
    row_processor=metro_delivery_degradation_processor,
)


def pop_latency_regression_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _p95_latency_item(row[0] or "(unknown)", row[1], row[2], row[3], {"pop": row[0]})


_reg(
    id="pop_latency_regression",
    category=InsightCategory.edge,
    title="PoP Latency Regression",
    description="Individual Fastly PoPs (datacenters) whose P95 edge latency regressed sharply vs. baseline — finer-grained than region or city latency",
    required_fields=["pop", "elapsed", "timestamp"],
    row_processor=pop_latency_regression_processor,
)


def http3_fallback_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    w_quic, w_total, b_quic, b_total = row
    w_share, b_share = (
        (round(w_quic * 100.0 / w_total, 1) if w_total else 0.0),
        (round(b_quic * 100.0 / b_total, 1) if b_total else 0.0),
    )
    return _item(
        "HTTP/3 (QUIC) adoption",
        w_share,
        b_share,
        "% QUIC",
        {
            "window_quic": int(w_quic or 0),
            "window_total": int(w_total or 0),
            "share_drop_pts": round(b_share - w_share, 1),
            "filters": {"transport": "tcp"},
        },
        "critical" if (b_share - w_share) >= 40 else "warning",
        baseline_label="baseline QUIC share",
    )


_reg(
    id="http3_fallback",
    category=InsightCategory.network,
    title="HTTP/3 → TCP Fallback Spike",
    description="A service-wide drop in QUIC (HTTP/3) share vs. baseline — clients failing to sustain QUIC and falling back to TCP (middlebox/UDP throttling)",
    required_fields=["transport", "timestamp"],
    row_processor=http3_fallback_processor,
)


def payload_compression_regression_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _url_rate_regression_processor(row, "% uncompressed", is_critical=bool((row[1] or 0) >= 0.90))


_reg(
    id="payload_compression_regression",
    category=InsightCategory.edge,
    title="Payload Compression Regression",
    description="Compressible responses (JS/CSS/HTML/JSON/SVG/XML) that flipped from compressed (gzip/br) to served uncompressed vs. baseline — a broken Accept-Encoding path or origin regression inflating egress and TTFB",
    required_fields=["url", "resp_header_content_encoding", "resp_bytes", "status"],
    row_processor=payload_compression_regression_processor,
)


def timeout_split_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    w_conn, b_conn, w_read, b_read = float(row[0] or 0), float(row[1] or 0), float(row[2] or 0), float(row[3] or 0)
    conn_regressed = w_conn >= b_conn * 2 and (w_conn - b_conn) >= 50
    read_regressed = w_read >= b_read * 2 and (w_read - b_read) >= 100
    if conn_regressed and (not read_regressed or (w_conn - b_conn) >= (w_read - b_read)):
        phase, cur, base = "connect", round(w_conn, 1), round(b_conn, 1)
    else:
        phase, cur, base = "read", round(w_read, 1), round(b_read, 1)
    meta = {
        "phase": phase,
        "connect_p95_ms": round(w_conn, 1),
        "baseline_connect_p95_ms": round(b_conn, 1),
        "read_p95_ms": round(w_read, 1),
        "baseline_read_p95_ms": round(b_read, 1),
        "window_requests": int(row[4] or 0),
    }
    return _item(
        f"Origin {phase} P95", cur, base, "ms (P95)", meta, "critical" if base > 0 and cur >= base * 3 else "warning"
    )


_reg(
    id="timeout_split",
    category=InsightCategory.origin,
    title="Origin Connect vs Read Timeout Split",
    description="Splits origin slowness into connect (TCP+TLS handshake) vs read (processing to first byte) phases and flags whichever P95 regressed — slow-connect points at origin/LB saturation, slow-read at app/DB processing",
    required_fields=["oconnect_ms", "ottfb"],
    row_processor=timeout_split_processor,
)
