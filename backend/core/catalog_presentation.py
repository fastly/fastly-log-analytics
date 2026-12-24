"""UI presentation constants for the log field catalog."""

from __future__ import annotations

_UI_CATEGORY_DEFS: tuple[tuple[str, str, dict[str, str]], ...] = (
    (
        "request",
        "Request",
        {
            "bg": "bg-blue-50/60 dark:bg-blue-950/40",
            "border": "border-blue-200/70 dark:border-blue-900/60",
            "dot": "bg-blue-500",
        },
    ),
    (
        "cache",
        "Cache",
        {
            "bg": "bg-amber-50/60 dark:bg-amber-950/40",
            "border": "border-amber-200/70 dark:border-amber-900/60",
            "dot": "bg-amber-500",
        },
    ),
    (
        "geo",
        "Geography",
        {
            "bg": "bg-emerald-50/60 dark:bg-emerald-950/40",
            "border": "border-emerald-200/70 dark:border-emerald-900/60",
            "dot": "bg-emerald-500",
        },
    ),
    (
        "network",
        "Network & Connection",
        {
            "bg": "bg-cyan-50/60 dark:bg-cyan-950/40",
            "border": "border-cyan-200/70 dark:border-cyan-900/60",
            "dot": "bg-cyan-500",
        },
    ),
    (
        "edge",
        "Edge Infrastructure",
        {
            "bg": "bg-violet-50/60 dark:bg-violet-950/40",
            "border": "border-violet-200/70 dark:border-violet-900/60",
            "dot": "bg-violet-500",
        },
    ),
    (
        "security",
        "Security",
        {
            "bg": "bg-rose-50/60 dark:bg-rose-950/40",
            "border": "border-rose-200/70 dark:border-rose-900/60",
            "dot": "bg-rose-500",
        },
    ),
    (
        "origin",
        "Origin",
        {
            "bg": "bg-yellow-50/60 dark:bg-yellow-950/40",
            "border": "border-yellow-200/70 dark:border-yellow-900/60",
            "dot": "bg-yellow-500",
        },
    ),
    (
        "quic",
        "QUIC / HTTP3",
        {
            "bg": "bg-indigo-50/60 dark:bg-indigo-950/40",
            "border": "border-indigo-200/70 dark:border-indigo-900/60",
            "dot": "bg-indigo-500",
        },
    ),
    (
        "io",
        "Image Optimization",
        {
            "bg": "bg-fuchsia-50/60 dark:bg-fuchsia-950/40",
            "border": "border-fuchsia-200/70 dark:border-fuchsia-900/60",
            "dot": "bg-fuchsia-500",
        },
    ),
)

VALID_UI_CATEGORIES: frozenset[str] = frozenset(cat_id for cat_id, _, _ in _UI_CATEGORY_DEFS)

_UI_CARD_ORDER: dict[str, int] = {
    fid: idx
    for idx, fid in enumerate(
        (
            "ip",
            "asn",
            "host",
            "url",
            "method",
            "status",
            "cache",
            "proto",
            "ua",
            "referer",
            "resp_header_content_encoding",
            "req_is_range",
            "ttl",
            "age",
            "hits",
            "digest",
            "content_type",
            "resp_vary",
            "cc_flags",
            "city",
            "region",
            "country",
            "metro",
            "tcp_rtt",
            "transport",
            "ploss",
            "rtt_min",
            "rtt_var",
            "retrans",
            "c_speed",
            "c_type",
            "delivery_rate",
            "data_segs_out",
            "pop",
            "backend",
            "edge",
            "server_region",
            "tls",
            "is_ipv6",
            "conn_requests",
            "fastly_error",
            "ddos_detected",
            "vcl_generation",
            "_bot_name",
            "_ngwaf_bot_name",
            "waf_sig_ind",
            "edge_score_reason_ind",
            "waf",
            "waf_resp",
            "waf_ms",
            "p_type",
            "p_desc",
            "ja3",
            "ja4",
            "tls_ciphers_sha",
            "tls_cipher",
            "ottfb",
            "ottlb",
            "ost",
            "obytes",
            "oip",
            "oretries",
            "bw",
            "q_rtt",
            "q_rtt_var",
            "q_lost",
            "q_cwnd",
            "io_input_format",
            "io_output_format",
        )
    )
}

_COMMON_FILTER_ORDER: dict[str, int] = {
    fid: idx
    for idx, fid in enumerate(
        (
            "ip",
            "url",
            "host",
            "method",
            "status",
            "ua",
            "country",
            "city",
            "asn",
            "p_type",
            "p_desc",
            "ja4",
            "ja3",
            "tls_cipher",
            "cache",
            "edge",
            "pop",
            "backend",
            "proto",
            "tls",
            "referer",
            "waf",
            "waf_resp",
        )
    )
}
