from __future__ import annotations

from backend.repositories.insights import InsightCategory, InsightDefinition
from backend.repositories.insights.definitions.sql_coalesced import (
    _ip_max_vs_p95_processor,
    _item,
    _mask_ip_if_needed,
    _reg,
    _scale_baseline,
)


def botnet_grouping_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    fp_col = context.get("fp_col", "ja4")
    return _item(
        row[0],
        row[1],
        row[3],
        "distinct IPs",
        {"requests": row[2], "ip_ratio": round(float(row[4]), 1), "filters": {fp_col: row[0]}},
        "critical" if row[1] >= 50 else "warning",
    )


_reg(
    id="botnet_grouping",
    category=InsightCategory.security,
    title="Botnet Grouping",
    description="TLS fingerprints (JA3/JA4) using far more distinct IPs than their baseline",
    required_fields=["ip", "timestamp"],
    row_processor=botnet_grouping_processor,
)


def new_probe_urls_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        row[0],
        row[1],
        None,
        "requests",
        {"error_pct": float(row[3]) if row[3] is not None else 0, "filters": {"url": row[0]}},
        "critical" if row[1] >= 5 else "warning",
    )


_reg(
    id="new_probe_urls",
    category=InsightCategory.security,
    title="New Probe URLs",
    description="Common attack patterns and sensitive paths appearing for the first time",
    required_fields=["url", "status", "timestamp"],
    row_processor=new_probe_urls_processor,
)


def waf_signal_spikes_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _item(
        row[0],
        row[1],
        _scale_baseline(row[2], context),
        "hits",
        {"spike_ratio": float(row[3]), "filters": {"waf_sig_ind": row[0]}},
        "critical" if float(row[3]) >= 10 else "warning",
    )


_reg(
    id="waf_signal_spikes",
    category=InsightCategory.security,
    title="WAF Signal Spikes",
    description="Security signals from the Next-Gen WAF showing unusual activity",
    required_fields=["waf_sig", "timestamp"],
    row_processor=waf_signal_spikes_processor,
)


def proxy_surge_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    p_type, w_cnt, _b_cnt, w_total_all, _b_total_all = row
    return _item(
        p_type,
        round(w_cnt * 100.0 / max(w_total_all, 1), 1),
        None,
        "% of traffic",
        {"requests": w_cnt, "filters": {"p_type": p_type}},
        "warning",
    )


def proxy_surge_severity(items: list[dict]) -> str:
    return "warning" if items else "clean"


_reg(
    id="proxy_surge",
    category=InsightCategory.security,
    title="Anonymizing Proxy Surge",
    description="Significant increase in traffic from known VPNs and anonymizing proxies",
    required_fields=["p_type", "timestamp"],
    row_processor=proxy_surge_processor,
    severity_logic=proxy_surge_severity,
)


def cipher_spread_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    label = (row[0] or "")[:12] + "…" if row[0] and len(row[0]) > 12 else (row[0] or "(unknown)")
    return _item(
        label,
        row[1],
        round(_scale_baseline(row[3], context), 1),
        "distinct IPs",
        {"requests": row[2], "baseline_total_ips": row[3], "sha": row[0], "filters": {"tls_ciphers_sha": row[0]}},
        "critical" if row[1] >= 50 else "warning",
    )


_reg(
    id="cipher_spread",
    category=InsightCategory.security,
    title="Cipher Fingerprint Clustering",
    description="TLS cipher suites being used by a suspiciously large and spiking number of distinct IPs",
    required_fields=["tls_ciphers_sha", "ip", "timestamp"],
    row_processor=cipher_spread_processor,
)


def request_size_anomaly_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _ip_max_vs_p95_processor(
        row, context, unit="bytes (max header)", max_key="max_bytes", avg_key="avg_bytes", crit_thresh=64000
    )


_reg(
    id="request_size_anomaly",
    category=InsightCategory.security,
    title="Oversized Request Headers",
    description="IPs sending headers significantly larger than their historical baseline, potential for DoS or exfiltration",
    required_fields=["ip", "req_header_bytes", "timestamp"],
    row_processor=request_size_anomaly_processor,
)


def connection_abuse_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _ip_max_vs_p95_processor(
        row, context, unit="reqs/conn (max)", max_key="max_conn_reqs", avg_key="avg_conn_reqs", crit_thresh=500
    )


_reg(
    id="connection_abuse",
    category=InsightCategory.security,
    title="Connection Reuse Anomaly",
    description="IPs making an unusually high number of requests per single TCP connection",
    required_fields=["ip", "conn_requests", "timestamp"],
    row_processor=connection_abuse_processor,
)


def _process_repeated_patterns(
    row: tuple, *, key_field: str, diversity_key: str, mask_key: bool, context: dict
) -> dict:
    entity = _mask_ip_if_needed(row[0], context) if mask_key else row[0]
    n_gaps, n_events = int(row[1] or 0), int(row[2] or 0)
    mean_interval, stddev = float(row[3] or 0), float(row[4] or 0)
    cv, modal_frac = float(row[5] or 0), float(row[6] or 0)
    diversity_val, span_s = int(row[7] or 0), int(row[8] or 0)
    mode_gap = int(row[9]) if row[9] is not None else None
    rps = round(n_events / span_s, 4) if span_s else 0.0
    score = round(100 * (0.625 * (1 - min(cv, 1.0)) + 0.375 * modal_frac))
    severity = "critical" if (score >= 90 and n_events >= 30) else ("warning" if score >= 70 else "info")
    meta = {
        "score": score,
        "cv": cv,
        "modal_frac": modal_frac,
        "mean_interval_s": mean_interval,
        "stddev_s": stddev,
        "mode_gap_s": mode_gap,
        "n_gaps": n_gaps,
        "n_events": n_events,
        "span_s": span_s,
        "rps": rps,
        diversity_key: diversity_val,
        "filters": {key_field: entity},
    }
    return _item(
        entity or "(unknown)", mean_interval, stddev, "s interval", meta, severity, baseline_label="jitter (σ)"
    )


def repeated_patterns_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _process_repeated_patterns(row, key_field="ip", diversity_key="distinct_ua", mask_key=True, context=context)


def repeated_patterns_severity(items: list[dict]) -> str:
    if not items:
        return "clean"
    if any(i.get("severity") == "critical" for i in items):
        return "critical"
    return "warning" if any(i.get("severity") == "warning" for i in items) else "info"


_reg(
    id="repeated_patterns",
    category=InsightCategory.security,
    title="Scripted Traffic Patterns",
    description="IPs sending requests on a highly regular cadence — automated scrapers, pollers, or cron-scheduled scripts that evade volumetric rate limits",
    required_fields=["ip", "timestamp"],
    row_processor=repeated_patterns_processor,
    severity_logic=repeated_patterns_severity,
)


def repeated_patterns_fp_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    return _process_repeated_patterns(
        row, key_field=context.get("fp_col", "ja4"), diversity_key="distinct_ip", mask_key=False, context=context
    )


_reg(
    id="repeated_patterns_fp",
    category=InsightCategory.security,
    title="Scripted Traffic Patterns (by TLS Fingerprint)",
    description="TLS fingerprints sending requests on a highly regular cadence — catches IP-rotating scrapers, pollers, or cron-scheduled scripts that share a stable TLS stack across many source addresses",
    required_fields=["ip", "timestamp"],
    row_processor=repeated_patterns_fp_processor,
    severity_logic=repeated_patterns_severity,
)


def low_and_slow_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    hits, distinct_paths, span_s, rps = int(row[1] or 0), int(row[2] or 0), int(row[3] or 0), float(row[4] or 0)
    return _item(
        ip or "(unknown)",
        distinct_paths,
        None,
        "sensitive paths",
        {"hits": hits, "distinct_paths": distinct_paths, "span_s": span_s, "rps": rps, "filters": {"ip": ip}},
        "critical" if distinct_paths >= 10 else "warning",
    )


_reg(
    id="low_and_slow",
    category=InsightCategory.security,
    title="Low and Slow Scans",
    description="IPs probing many sensitive / vulnerability paths at a deliberately low request rate spread over a long span — designed to evade rate limits",
    required_fields=["ip", "url"],
    row_processor=low_and_slow_processor,
)


def credential_enumeration_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    w_denied, w_attempts, w_paths, b_denied = int(row[1] or 0), int(row[2] or 0), int(row[3] or 0), int(row[4] or 0)
    fail_rate = round(w_denied * 100.0 / w_attempts, 1) if w_attempts else 0.0
    return _item(
        ip or "(unknown)",
        w_denied,
        b_denied,
        "denied (401/403)",
        {
            "attempts": w_attempts,
            "denied": w_denied,
            "fail_rate_pct": fail_rate,
            "distinct_paths": w_paths,
            "filters": {"ip": ip},
        },
        "critical" if w_denied >= 100 else "warning",
        baseline_label="baseline denied",
    )


_reg(
    id="credential_enumeration",
    category=InsightCategory.security,
    title="Credential Enumeration / Brute Force",
    description="IPs generating a spike of 401/403 responses on authentication paths (login, auth, OAuth, password reset) — credential stuffing or brute force",
    required_fields=["ip", "url", "status"],
    row_processor=credential_enumeration_processor,
)


def content_discovery_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    w_404, w_total, distinct_404, b_404 = int(row[1] or 0), int(row[2] or 0), int(row[3] or 0), int(row[4] or 0)
    ratio = round(w_404 * 100.0 / w_total, 1) if w_total else 0.0
    return _item(
        ip or "(unknown)",
        w_404,
        b_404,
        "404s",
        {
            "requests": w_total,
            "not_found": w_404,
            "not_found_rate_pct": ratio,
            "distinct_404_urls": distinct_404,
            "filters": {"ip": ip},
        },
        "critical" if w_404 >= 100 else "warning",
        baseline_label="baseline 404s",
    )


_reg(
    id="content_discovery",
    category=InsightCategory.security,
    title="Content-Discovery Scanning",
    description="IPs generating a burst of 404s across many distinct URLs — directory / endpoint enumeration probing for hidden or vulnerable paths",
    required_fields=["ip", "url", "status"],
    row_processor=content_discovery_processor,
)


def session_harvesting_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    w_sessions, w_reqs, b_sessions = int(row[1] or 0), int(row[2] or 0), int(row[3] or 0)
    return _item(
        ip or "(unknown)",
        w_sessions,
        b_sessions,
        "distinct sessions",
        {
            "requests": w_reqs,
            "distinct_sessions": w_sessions,
            "baseline_distinct_sessions": b_sessions,
            "filters": {"ip": ip},
        },
        "critical" if w_sessions >= 100 else "warning",
        baseline_label="baseline sessions",
    )


_reg(
    id="session_harvesting",
    category=InsightCategory.security,
    title="Session-ID Harvesting",
    description="A single IP presenting a large, spiking number of distinct sessions vs. baseline — session-token brute forcing, cookie replay, or credential stuffing that mints a fresh session per attempt",
    required_fields=["ip", "edge_sid"],
    row_processor=session_harvesting_processor,
)


def ddos_detection_events_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    bucket = str(row[0] or "(unknown)")
    ddos_reqs = int(row[1] or 0)
    total = int(row[2] or 0)
    ddos_pct = round(ddos_reqs * 100.0 / total, 1) if total > 0 else 0.0
    severity = "critical" if ddos_pct >= 10.0 or ddos_reqs >= 100 else "warning"
    return _item(
        bucket,
        ddos_reqs,
        None,
        "reqs",
        {
            "requests": total,
            "ddos_pct": ddos_pct,
            "filters": {"ddos_detected": "true"},
        },
        severity,
    )


_reg(
    id="ddos_detection_events",
    category=InsightCategory.security,
    title="DDoS Detection Events",
    description="Time windows where Fastly DDoS detection flagged requests (fastly.ddos_detected)",
    required_fields=["ddos_detected", "timestamp"],
    row_processor=ddos_detection_events_processor,
)


def crawler_disparity_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    from backend.utils.bot_sources import resolve_bot_display_name

    brand = resolve_bot_display_name(row[0], default="Other Bot")
    w_crawls, w_referrals = int(row[1] or 0), int(row[2] or 0)
    if len(row) >= 8:
        w_bytes, c_per_r, b_c_per_r = int(row[3] or 0), float(row[4] or 0), float(row[5] or 0)
        bytes_per_r, b_bytes_per_r = float(row[6] or 0), float(row[7] or 0)
        bw_pct = round(float(row[8] or 0), 2) if len(row) >= 9 else 0.0
    else:
        w_bytes, c_per_r, b_c_per_r = 0, float(row[3] or 0), float(row[4] or 0)
        bytes_per_r = b_bytes_per_r = bw_pct = 0.0
    is_crit = c_per_r >= 5000 or w_bytes >= 500_000_000 or (bw_pct >= 10.0 and w_referrals == 0)
    meta = {
        "crawls": w_crawls,
        "referrals": w_referrals,
        "w_bytes": w_bytes,
        "bandwidth_share_pct": bw_pct,
        "crawls_per_referral": c_per_r,
        "baseline_crawls_per_referral": b_c_per_r,
        "bytes_per_referral": bytes_per_r,
        "baseline_bytes_per_referral": b_bytes_per_r,
        **({"filters": {"ua": row[0]}} if row[0] else {}),
    }
    return _item(brand, c_per_r, b_c_per_r, "crawls/referral", meta, "critical" if is_crit else "warning")


_reg(
    id="crawler_disparity",
    category=InsightCategory.security,
    title="Bot & Crawler Referral & Bandwidth Disparity",
    description="Identifies bots, scrapers, and search/AI crawlers consuming high request volume and egress bandwidth while driving negligible human referral traffic back to the platform",
    required_fields=["ua", "referer", "ip", "resp_bytes", "timestamp"],
    row_processor=crawler_disparity_processor,
)


def stale_browser_version_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    label, w_reqs, w_ips, surge = row[0] or "Unknown Chrome", int(row[1] or 0), int(row[2] or 0), float(row[3] or 0)
    return _item(
        label,
        w_reqs,
        w_ips,
        "requests",
        {"requests": w_reqs, "ips": w_ips, "surge_ratio": surge},
        "critical" if surge >= 5.0 else "warning",
        baseline_label="distinct IPs",
    )


_reg(
    id="stale_browser_version",
    category=InsightCategory.security,
    title="Stale Headless Browser",
    description="Detects anomalous clusters of request traffic using stale Chrome major versions, a standard fingerprint for un-updated Puppeteer/Playwright headless bots",
    required_fields=["ua", "ip", "timestamp"],
    row_processor=stale_browser_version_processor,
)


def orphaned_deep_crawl_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ip = _mask_ip_if_needed(row[0], context)
    w_reqs, w_distinct, b_reqs, reqs_per_url, surge = (
        int(row[1] or 0),
        int(row[2] or 0),
        int(row[3] or 0),
        float(row[4] or 0),
        float(row[5] or 0),
    )
    return _item(
        ip or "(unknown)",
        w_reqs,
        b_reqs,
        "requests",
        {
            "requests": w_reqs,
            "distinct_urls": w_distinct,
            "requests_per_url": reqs_per_url,
            "surge_ratio": surge,
            "filters": {"ip": ip},
        },
        "critical" if reqs_per_url >= 20.0 else "warning",
    )


_reg(
    id="orphaned_deep_crawl",
    category=InsightCategory.security,
    title="Orphaned Deep Crawl",
    description="Flags client IPs performing direct, deep scans of nested catalog/database resource routes with empty HTTP referer headers",
    required_fields=["ip", "url", "referer", "timestamp"],
    row_processor=orphaned_deep_crawl_processor,
)


def residential_fingerprint_dispersion_processor(row: tuple, definition: InsightDefinition, context: dict) -> dict:
    ja4, w_ips, w_asns, w_requests, b_ips, asn_expansion = (
        row[0] or "(empty)",
        int(row[1] or 0),
        int(row[2] or 0),
        int(row[3] or 0),
        int(row[4] or 0),
        float(row[5] or 0),
    )
    return _item(
        ja4,
        w_asns,
        b_ips,
        "ASNs",
        {
            "ja4": ja4,
            "ips": w_ips,
            "asns": w_asns,
            "requests": w_requests,
            "asn_expansion_ratio": asn_expansion,
            **({"filters": {"ja4": ja4}} if ja4 and ja4 != "(empty)" else {}),
        },
        "critical" if asn_expansion >= 3.0 else "warning",
        baseline_label="baseline IPs",
    )


_reg(
    id="residential_fingerprint_dispersion",
    category=InsightCategory.security,
    title="Residential Fingerprint Dispersion",
    description="Identifies identical TLS/TCP client handshakes distributed across multiple residential ASNs, signaling rotated botnet scans evading ASN blocks",
    required_fields=["ja4", "ip", "asn", "p_type", "timestamp"],
    row_processor=residential_fingerprint_dispersion_processor,
)
