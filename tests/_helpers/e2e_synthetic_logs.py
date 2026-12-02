#!/usr/bin/env python3
"""Offline synthetic log fixture seeder for Playwright E2E setup."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

for _p in (Path.cwd(), Path("/app"), Path(__file__).resolve().parents[2]):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from backend.config import list_configs, load_config, save_config  # noqa: E402
from backend.core.catalog import LOG_FIELD_CATALOG  # noqa: E402
from backend.core.metadata.base import closing_pg_pool, ensure_pg_schema  # noqa: E402

COUNTRIES = [
    "US",
    "GB",
    "DE",
    "JP",
    "BR",
    "IN",
    "AU",
    "FR",
    "CA",
    "NL",
    "SG",
    "ES",
    "IT",
    "SE",
    "KR",
    "MX",
    "ZA",
    "CH",
    "PL",
    "IE",
]
_CW = [
    0.35,
    0.08,
    0.07,
    0.06,
    0.05,
    0.05,
    0.04,
    0.04,
    0.04,
    0.03,
    0.03,
    0.02,
    0.02,
    0.02,
    0.02,
    0.02,
    0.02,
    0.01,
    0.01,
    0.01,
]
COUNTRY_WEIGHTS = [w / sum(_CW) for w in _CW]

COUNTRY_GEO_MAP = {
    "US": {"city": "New York", "metro": "501", "lat": 40.7128, "lon": -74.0060, "region": "NY"},
    "GB": {"city": "London", "metro": "826", "lat": 51.5074, "lon": -0.1278, "region": "ENG"},
    "DE": {"city": "Frankfurt", "metro": "276", "lat": 50.1109, "lon": 8.6821, "region": "HE"},
    "JP": {"city": "Tokyo", "metro": "392", "lat": 35.6762, "lon": 139.6503, "region": "13"},
    "BR": {"city": "Sao Paulo", "metro": "076", "lat": -23.5505, "lon": -46.6333, "region": "SP"},
    "IN": {"city": "Mumbai", "metro": "356", "lat": 19.0760, "lon": 72.8777, "region": "MH"},
    "AU": {"city": "Sydney", "metro": "036", "lat": -33.8688, "lon": 151.2093, "region": "NSW"},
    "FR": {"city": "Paris", "metro": "250", "lat": 48.8566, "lon": 2.3522, "region": "IDF"},
    "CA": {"city": "Toronto", "metro": "124", "lat": 43.6532, "lon": -79.3832, "region": "ON"},
    "NL": {"city": "Amsterdam", "metro": "528", "lat": 52.3676, "lon": 4.9041, "region": "NH"},
    "SG": {"city": "Singapore", "metro": "702", "lat": 1.3521, "lon": 103.8198, "region": "SG"},
    "ES": {"city": "Madrid", "metro": "724", "lat": 40.4168, "lon": -3.7038, "region": "MD"},
    "IT": {"city": "Milan", "metro": "380", "lat": 45.4642, "lon": 9.1900, "region": "25"},
    "SE": {"city": "Stockholm", "metro": "752", "lat": 59.3293, "lon": 18.0686, "region": "AB"},
    "KR": {"city": "Seoul", "metro": "410", "lat": 37.5665, "lon": 126.9780, "region": "11"},
    "MX": {"city": "Mexico City", "metro": "484", "lat": 19.4326, "lon": -99.1332, "region": "DIF"},
    "ZA": {"city": "Johannesburg", "metro": "710", "lat": -26.2041, "lon": 28.0473, "region": "GP"},
    "CH": {"city": "Zurich", "metro": "756", "lat": 47.3769, "lon": 8.5417, "region": "ZH"},
    "PL": {"city": "Warsaw", "metro": "616", "lat": 52.2297, "lon": 21.0122, "region": "MZ"},
    "IE": {"city": "Dublin", "metro": "372", "lat": 53.3498, "lon": -6.2603, "region": "L"},
}

POP_COORDS = {
    "IAD": (38.95, -77.45),
    "LHR": (51.47, -0.45),
    "NRT": (35.77, 140.39),
    "SYD": (-33.94, 151.18),
    "SFO": (37.62, -122.38),
    "FRA": (50.03, 8.57),
    "CDG": (49.01, 2.55),
    "SIN": (1.36, 103.99),
    "ORD": (41.98, -87.90),
    "DFW": (32.90, -97.04),
    "AMS": (52.31, 4.76),
    "HKG": (22.31, 113.91),
    "JFK": (40.64, -73.78),
    "LAX": (33.94, -118.41),
    "MIA": (25.79, -80.29),
    "SEA": (47.45, -122.31),
    "DEN": (39.86, -104.67),
    "ATL": (33.64, -84.43),
    "BOS": (42.36, -71.01),
    "YYZ": (43.68, -79.62),
}
POPS = list(POP_COORDS.keys())
_IP_POOL_SIZE = 254 * 254
ASN_POOL_SIZE = 3000
GEO_CELLS_PER_COUNTRY = 24
_VECTOR_POOLS: dict[str, Any] = {}

HOSTS = ["www.example.com", "api.example.com", "assets.example.com"]
HOST_WEIGHTS = [0.75, 0.20, 0.05]
METHODS = ["GET", "POST", "HEAD", "OPTIONS", "PUT", "DELETE"]
METHOD_WEIGHTS = [0.85, 0.10, 0.02, 0.01, 0.01, 0.01]
PROTOCOLS = ["HTTP/2", "HTTP/1.1", "HTTP/3"]
PROTO_WEIGHTS = [0.70, 0.20, 0.10]
NORMAL_STATUSES = [200, 204, 301, 302, 304, 400, 401, 403, 404, 500, 502, 503]
_NSW = [0.72, 0.05, 0.02, 0.01, 0.10, 0.01, 0.005, 0.01, 0.05, 0.01, 0.005, 0.01]
NORMAL_STATUS_WEIGHTS = [w / sum(_NSW) for w in _NSW]
CACHE_NORMAL = ["HIT", "HIT-CLUSTER", "MISS", "PASS", "ERROR"]
CACHE_NORMAL_WEIGHTS = [0.70, 0.12, 0.12, 0.05, 0.01]
ORIGIN_FETCH_STATES = ["MISS", "PASS", "ERROR"]
ORIGIN_IPS = [f"203.0.113.{octet}" for octet in range(10, 18)]

USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/128.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:129.0) Gecko/20100101 Firefox/129.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/127.0.0.0 Safari/537.36",
]
BOT_USER_AGENTS = [
    "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
    "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)",
    "Mozilla/5.0 (compatible; YandexBot/3.0; +http://yandex.com/bots)",
    "AhrefsBot/7.0; +http://ahrefs.com/robot/",
    "SemrushBot/7~bl; +http://www.semrush.com/bot.html",
    "python-requests/2.31.0",
    "Scrapy/2.11.0 (+https://scrapy.org)",
]
BOT_CATEGORIES = ["Search Engine", "SEO / Analytics", "Social Media", "AI Crawler", "Automated Scraper"]
NGWAF_SIGNALS = ["DATACENTER", "SUSPICIOUS-UA", "SCRAPER", "SQLI-PROBE", "XSS-PROBE", "RATE-LIMIT"]
URL_PATHS = [
    "/",
    "/index.html",
    "/products",
    "/products/search",
    "/api/v1/catalog",
    "/api/v2/checkout",
    "/api/v1/auth/login",
    "/api/v1/user/profile",
    "/assets/app.js",
    "/assets/styles.css",
    "/images/hero.webp",
    "/images/logo.png",
    "/docs/getting-started",
    "/blog/announcements",
]


def _ensure_vector_pools() -> dict[str, Any]:
    if not _VECTOR_POOLS:
        _VECTOR_POOLS["ip"] = np.array(
            [f"198.51.{(i // 254) & 0xFF}.{i % 254 + 1}" for i in range(_IP_POOL_SIZE)],
            dtype=object,
        )
        _VECTOR_POOLS["ja3"] = np.array([f"ja3-{i:04x}" for i in range(250)], dtype=object)
        _VECTOR_POOLS["ja4"] = np.array([f"ja4-{i:04x}" for i in range(250)], dtype=object)
        _VECTOR_POOLS["sess"] = np.array([f"sess_{i:08x}" for i in range(500)], dtype=object)
        _VECTOR_POOLS["countries"] = np.array(COUNTRIES, dtype=object)
        _VECTOR_POOLS["cities"] = np.array([COUNTRY_GEO_MAP[c]["city"] for c in COUNTRIES], dtype=object)
        _VECTOR_POOLS["metros"] = np.array([COUNTRY_GEO_MAP[c]["metro"] for c in COUNTRIES], dtype=object)
        _VECTOR_POOLS["lats"] = np.array([COUNTRY_GEO_MAP[c]["lat"] for c in COUNTRIES], dtype=np.float64)
        _VECTOR_POOLS["lons"] = np.array([COUNTRY_GEO_MAP[c]["lon"] for c in COUNTRIES], dtype=np.float64)
        _VECTOR_POOLS["regions"] = np.array([COUNTRY_GEO_MAP[c]["region"] for c in COUNTRIES], dtype=object)
        _VECTOR_POOLS["asns"] = np.arange(1000, 1000 + ASN_POOL_SIZE, dtype=np.int32)
        zipf = 1.0 / np.arange(1, ASN_POOL_SIZE + 1) ** 1.1
        _VECTOR_POOLS["asn_weights"] = zipf / zipf.sum()
        _VECTOR_POOLS["urls"] = np.array(URL_PATHS, dtype=object)
        _VECTOR_POOLS["uas"] = np.array(USER_AGENTS, dtype=object)
    return _VECTOR_POOLS


def _physical_rtts(rtt_min: Any, tcp_rtt: Any, pop: Any, lat: Any, lon: Any) -> tuple[Any, Any]:
    """Raise RTTs to the light-in-fibre floor (100 km/ms) so only genuinely odd rows look like proxies."""
    labels, inverse = np.unique(np.asarray(pop, dtype=object).astype(str), return_inverse=True)
    pop_lat = np.array([POP_COORDS.get(label, (38.0, -97.0))[0] for label in labels])[inverse]
    pop_lon = np.array([POP_COORDS.get(label, (38.0, -97.0))[1] for label in labels])[inverse]
    p1, p2 = np.radians(lat), np.radians(pop_lat)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(pop_lon - lon) / 2) ** 2
    distance_km = 6371 * 2 * np.arcsin(np.sqrt(a))
    floor_us = (distance_km * 10).astype(np.int64)
    rtt_min = np.maximum(rtt_min, floor_us).astype(np.int32)
    return rtt_min, np.maximum(tcp_rtt, rtt_min).astype(np.int32)


def generate_columns(
    n: int,
    start_ms: int,
    end_ms: int,
    scenario: str,
    rng: np.random.Generator,
) -> dict[str, Any]:
    """Generate realistic columnar data for n E2E fixture log events."""
    pools = _ensure_vector_pools()
    span_ms = max(end_ms - start_ms, 1)
    u = rng.uniform(0, 1, size=n)
    if scenario == "diurnal":
        phase = 2 * math.pi * ((start_ms / 1000 / 3600) % 24 - 6) / 24
        ts_ms = start_ms + (((u + 0.2 * np.sin(2 * math.pi * u + phase)) % 1.0) * span_ms).astype(np.int64)
    elif scenario == "ddos-spike":
        spike_center, spike_radius = start_ms + span_ms // 2, min(span_ms // 8, 15 * 60 * 1000)
        is_spike = rng.random(n) < 0.40
        spike_ts = rng.integers(spike_center - spike_radius, spike_center + spike_radius, size=n, dtype=np.int64)
        ts_ms = np.where(is_spike, spike_ts, (start_ms + u * span_ms).astype(np.int64))
    elif scenario == "origin-5xx-outage":
        outage_start = start_ms + span_ms // 2
        outage_end = outage_start + min(span_ms // 4, 30 * 60 * 1000)
        ts_ms = (start_ms + u * span_ms).astype(np.int64)
    else:
        ts_ms = (start_ms + u * span_ms).astype(np.int64)

    ts_us = ts_ms * 1000
    host = rng.choice(HOSTS, size=n, p=HOST_WEIGHTS)
    method = rng.choice(METHODS, size=n, p=METHOD_WEIGHTS)
    proto = rng.choice(PROTOCOLS, size=n, p=PROTO_WEIGHTS)
    country_idx = rng.choice(len(COUNTRIES), size=n, p=COUNTRY_WEIGHTS)
    country = pools["countries"][country_idx]
    pop = rng.choice(POPS, size=n)

    city = pools["cities"][country_idx]
    metro = pools["metros"][country_idx]
    geo_cell = rng.integers(0, GEO_CELLS_PER_COUNTRY, size=n)
    lat = pools["lats"][country_idx] + (geo_cell % 6 - 2.5) * 0.4
    lon = pools["lons"][country_idx] + (geo_cell // 6 - 1.5) * 0.4
    region = pools["regions"][country_idx]

    url = pools["urls"][rng.integers(0, len(URL_PATHS), size=n)]
    ip_int = rng.integers(0, _IP_POOL_SIZE, size=n)
    ip = pools["ip"][ip_int]
    ua = pools["uas"][rng.integers(0, len(USER_AGENTS), size=n)]
    asn = rng.choice(pools["asns"], size=n, p=pools["asn_weights"])

    if scenario == "origin-5xx-outage":
        in_outage = (ts_ms >= outage_start) & (ts_ms <= outage_end)
        status = rng.choice(NORMAL_STATUSES, size=n, p=NORMAL_STATUS_WEIGHTS).astype(np.int32)
        outage_statuses = rng.choice([502, 503, 504], size=n, p=[0.25, 0.65, 0.10]).astype(np.int32)
        status = np.where(in_outage, outage_statuses, status)
        cache = rng.choice(CACHE_NORMAL, size=n, p=CACHE_NORMAL_WEIGHTS)
        outage_cache = rng.choice(["MISS", "PASS", "ERROR"], size=n, p=[0.75, 0.20, 0.05])
        cache = np.where(in_outage, outage_cache, cache)
    elif scenario == "ddos-spike":
        status = rng.choice(NORMAL_STATUSES, size=n, p=NORMAL_STATUS_WEIGHTS).astype(np.int32)
        spike_statuses = rng.choice([429, 503, 200], size=n, p=[0.60, 0.25, 0.15]).astype(np.int32)
        status = np.where(is_spike, spike_statuses, status)
        cache = rng.choice(CACHE_NORMAL, size=n, p=CACHE_NORMAL_WEIGHTS)
        spike_cache = rng.choice(["MISS", "PASS"], size=n, p=[0.85, 0.15])
        cache = np.where(is_spike, spike_cache, cache)
        ip = np.where(is_spike, rng.choice(["203.0.113.55", "203.0.113.88", "198.51.100.99"], size=n), ip)
        url = np.where(is_spike, rng.choice(["/api/v1/auth/login", "/api/v2/checkout"], size=n), url)
        asn = np.where(is_spike, 13335, asn)
    elif scenario == "bot-scrape":
        status = rng.choice([200, 301, 304, 403, 404, 429], size=n, p=[0.65, 0.05, 0.15, 0.05, 0.08, 0.02]).astype(
            np.int32
        )
        cache = rng.choice(CACHE_NORMAL, size=n, p=CACHE_NORMAL_WEIGHTS)
        ua = rng.choice(BOT_USER_AGENTS, size=n)
    else:
        status = rng.choice(NORMAL_STATUSES, size=n, p=NORMAL_STATUS_WEIGHTS).astype(np.int32)
        cache = rng.choice(CACHE_NORMAL, size=n, p=CACHE_NORMAL_WEIGHTS)

    if scenario == "slow-network":
        elapsed = np.clip(rng.lognormal(mean=np.log(800), sigma=0.8, size=n).astype(np.int32), 100, 30_000)
        tls_time = np.clip(rng.lognormal(mean=np.log(250), sigma=0.6, size=n), 50, 2000).astype(np.int32)
        ottfb = (elapsed * rng.uniform(0.3, 0.7, size=n)).astype(np.int32)
        ottlb = (ottfb + rng.lognormal(mean=np.log(50), sigma=0.8, size=n)).astype(np.int32)
        ttfb = (elapsed * rng.uniform(0.7, 0.95, size=n)).astype(np.int32)
        waf_ms = np.clip(rng.lognormal(mean=np.log(8), sigma=0.4, size=n), 1, 100).astype(np.int32)
        tcp_rtt = np.clip(rng.lognormal(mean=np.log(180000), sigma=0.6, size=n).astype(np.int32), 10000, 2000000)
        rtt_min = np.clip((tcp_rtt * rng.uniform(0.5, 0.8, size=n)).astype(np.int32), 5000, None)
        rtt_var = np.clip((tcp_rtt * rng.uniform(0.05, 0.25, size=n)).astype(np.int32), 1000, None)
        ploss = rng.choice([0.0, 0.005, 0.01, 0.02, 0.05, 0.10], size=n, p=[0.60, 0.12, 0.10, 0.08, 0.06, 0.04])
    elif scenario == "origin-5xx-outage":
        elapsed = rng.lognormal(mean=np.log(25), sigma=1.0, size=n).astype(np.int32)
        ottfb = (elapsed * rng.uniform(0.1, 0.7, size=n)).astype(np.int32)
        ottlb = (ottfb + 10).astype(np.int32)
        outage_elapsed = rng.integers(2000, 8000, size=n, dtype=np.int32)
        elapsed = np.where(in_outage, outage_elapsed, elapsed)
        ottfb = np.where(in_outage, (outage_elapsed * 0.9).astype(np.int32), ottfb)
        ottlb = np.where(in_outage, outage_elapsed, ottlb)
        ttfb = (elapsed * 0.85).astype(np.int32)
        tls_time = np.clip(rng.lognormal(mean=np.log(35), sigma=0.4, size=n), 10, 500).astype(np.int32)
        waf_ms = np.clip(rng.lognormal(mean=np.log(4), sigma=0.3, size=n), 1, 50).astype(np.int32)
        tcp_rtt = np.clip(rng.lognormal(mean=np.log(25000), sigma=0.5, size=n).astype(np.int32), 1000, 500000)
        rtt_min = np.clip((tcp_rtt * rng.uniform(0.7, 0.9, size=n)).astype(np.int32), 500, None)
        rtt_var = np.clip((tcp_rtt * rng.uniform(0.01, 0.12, size=n)).astype(np.int32), 100, None)
        ploss = rng.choice([0.0, 0.001, 0.005, 0.01, 0.02], size=n, p=[0.92, 0.04, 0.02, 0.01, 0.01])
    else:
        elapsed = np.clip(rng.lognormal(mean=np.log(25), sigma=1.0, size=n).astype(np.int32), 1, 10_000)
        ttfb = (elapsed * rng.uniform(0.2, 0.8, size=n)).astype(np.int32)
        ottfb = np.where(cache == "HIT", 0, (elapsed * rng.uniform(0.3, 0.8, size=n)).astype(np.int32))
        ottlb = np.where(
            cache == "HIT", 0, (ottfb + rng.lognormal(mean=np.log(10), sigma=0.5, size=n)).astype(np.int32)
        )
        tls_time = np.clip(rng.lognormal(mean=np.log(35), sigma=0.4, size=n), 5, 500).astype(np.int32)
        waf_ms = np.clip(rng.lognormal(mean=np.log(3), sigma=0.4, size=n), 1, 50).astype(np.int32)
        tcp_rtt = np.clip(rng.lognormal(mean=np.log(25000), sigma=0.5, size=n).astype(np.int32), 1000, 500000)
        rtt_min = np.clip((tcp_rtt * rng.uniform(0.7, 0.9, size=n)).astype(np.int32), 500, None)
        rtt_var = np.clip((tcp_rtt * rng.uniform(0.01, 0.12, size=n)).astype(np.int32), 100, None)
        ploss = rng.choice([0.0, 0.001, 0.005, 0.01, 0.02], size=n, p=[0.95, 0.02, 0.01, 0.01, 0.01])

    rtt_min, tcp_rtt = _physical_rtts(rtt_min, tcp_rtt, pop, lat, lon)

    resp_bytes = np.clip(rng.lognormal(mean=np.log(8_000), sigma=1.5, size=n).astype(np.int64), 100, 25_000_000)
    req_bytes = np.clip(rng.lognormal(mean=np.log(1_000), sigma=0.8, size=n).astype(np.int64), 40, 500_000)
    req_header_bytes = np.clip(rng.lognormal(mean=np.log(700), sigma=0.5, size=n).astype(np.int64), 120, 16_000)
    conn_requests = np.clip(rng.geometric(0.12, size=n), 1, 400).astype(np.int32)
    ttl = rng.choice([0, 300, 3600, 86400], size=n, p=[0.25, 0.35, 0.30, 0.10]).astype(np.int32)

    bot_cat = rng.choice(BOT_CATEGORIES, size=n)
    is_bot = rng.random(n) < (0.80 if scenario == "bot-scrape" else 0.12)
    waf_sig = rng.choice(NGWAF_SIGNALS, size=n)
    has_waf_sig = rng.random(n) < (0.50 if scenario in {"bot-scrape", "ddos-spike"} else 0.05)

    origin_fetch = np.isin(cache, ORIGIN_FETCH_STATES)
    ost = status.astype(object)
    ost[~origin_fetch] = None
    oip = rng.choice(np.array(ORIGIN_IPS, dtype=object), size=n)
    oip[~origin_fetch] = None

    return {
        "timestamp": ts_us,
        "ip": ip,
        "status": status,
        "elapsed": elapsed,
        "cache": cache,
        "resp_bytes": resp_bytes,
        "host": host,
        "url": url,
        "method": method,
        "proto": proto,
        "ua": ua,
        "req_bytes": req_bytes,
        "pop": pop,
        "ttfb": ttfb,
        "ottfb": ottfb,
        "ottlb": ottlb,
        "tls_time": tls_time,
        "waf_ms": waf_ms,
        "ttl": ttl,
        "country": country,
        "asn": asn,
        "city": city,
        "metro": metro,
        "lat": lat,
        "lon": lon,
        "region": region,
        "tcp_rtt": tcp_rtt,
        "rtt_min": rtt_min,
        "rtt_var": rtt_var,
        "ploss": ploss,
        "ja3": pools["ja3"][ip_int % 250],
        "ja4": pools["ja4"][ip_int % 250],
        "cookie_session": pools["sess"][ip_int % 500],
        "bot_category": np.where(is_bot, bot_cat, None),
        "waf_signal": np.where(has_waf_sig, waf_sig, None),
        "ost": ost,
        "oip": oip,
        "req_header_bytes": req_header_bytes,
        "conn_requests": conn_requests,
        "_source_file": np.full(n, f"synthetic://e2e/{int(time.time())}", dtype=object),
    }


def cols_to_arrow_table(cols: dict[str, Any], schema: pa.Schema) -> pa.Table:
    """Build pa.Table matching schema, defaulting omitted catalog columns."""
    n_rows = len(next(iter(cols.values())))
    arrays = []
    for field in schema:
        if field.name in cols:
            arr = pa.array(cols[field.name], type=None)
            arrays.append(arr.cast(field.type, safe=False) if arr.type != field.type else arr)
        elif pa.types.is_string(field.type):
            arrays.append(pa.array([f"dummy_{field.name}"] * n_rows, type=field.type))
        elif pa.types.is_integer(field.type) or pa.types.is_timestamp(field.type):
            arrays.append(pa.array([0] * n_rows, type=field.type))
        elif pa.types.is_floating(field.type):
            arrays.append(pa.array([0.0] * n_rows, type=field.type))
        elif pa.types.is_boolean(field.type):
            arrays.append(pa.array([False] * n_rows, type=field.type))
        else:
            arrays.append(pa.nulls(n_rows, type=field.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def get_arrow_schema(log_fields: dict[str, Any] | None = None) -> pa.Schema:
    type_map = {
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "VARCHAR": pa.string(),
        "USMALLINT": pa.int32(),
        "INTEGER": pa.int32(),
        "UBIGINT": pa.int64(),
        "BIGINT": pa.int64(),
        "DOUBLE": pa.float64(),
        "BOOLEAN": pa.bool_(),
    }
    fields = [
        pa.field(f["id"], type_map.get(str(f.get("sql_type", "VARCHAR")).upper(), pa.string()))
        for f in LOG_FIELD_CATALOG
        if f.get("group") not in ("METRICS", "VIRTUAL", "INTERNAL")
    ]
    seen = {f.name for f in fields}
    for cf in (log_fields or {}).get("custom_fields") or []:
        name = cf.get("name")
        if name and name not in seen:
            fields.append(pa.field(name, type_map.get(str(cf.get("type", "VARCHAR")).upper(), pa.string())))
            seen.add(name)
    if "_source_file" not in seen:
        fields.append(pa.field("_source_file", pa.string()))
    return pa.schema(fields)


def _buffer_dir(src: dict[str, Any], base_dir: Path | None = None) -> Path:
    bucket = src.get("s3_bucket") or src.get("fos_bucket") or src.get("service_id") or "default"
    root = Path(base_dir) if base_dir is not None else Path()
    return root / "cache" / str(bucket) / "buffer"


def seed_local_buffer(
    src: dict[str, Any],
    *,
    scenario: str,
    rows: int,
    start_dt: datetime,
    end_dt: datetime,
    batch_size: int = 25_000,
    file_rows: int = 50_000,
    seed: int = 42,
    clean: bool = False,
    base_dir: Path | None = None,
) -> int:
    """Write synthetic Parquet fixtures into the local E2E sandbox buffer."""
    buf_dir = _buffer_dir(src, base_dir=base_dir)
    buf_dir.mkdir(parents=True, exist_ok=True)
    if clean:
        for path in buf_dir.glob("*.parquet"):
            path.unlink(missing_ok=True)

    schema = get_arrow_schema(src.get("log_fields", {}))
    start_ms, end_ms = int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)
    rng = np.random.default_rng(seed)
    rows_remaining, file_idx = rows, 0

    while rows_remaining > 0:
        rows_this_file = min(file_rows, rows_remaining)
        fpath = buf_dir / f"synth_{scenario}_{int(time.time())}_{file_idx:04d}.parquet"
        writer = pq.ParquetWriter(fpath, schema, compression="zstd", compression_level=1)
        written = 0
        while written < rows_this_file:
            n = min(batch_size, rows_this_file - written)
            cols = generate_columns(n, start_ms, end_ms, scenario, rng)
            tbl = cols_to_arrow_table(cols, schema).sort_by([("timestamp", "ascending"), ("ip", "ascending")])
            writer.write_table(tbl)
            written += n
        writer.close()
        rows_remaining -= rows_this_file
        file_idx += 1
    return 0


def seed_clickhouse(
    src: dict[str, Any],
    *,
    scenario: str,
    rows: int,
    start_dt: datetime,
    end_dt: datetime,
    batch_size: int = 25_000,
    seed: int = 42,
    clean: bool = False,
) -> int:
    """Insert synthetic E2E fixture batches directly into ClickHouse serving tables."""
    from backend.core.clickhouse import (
        CLICKHOUSE_HIGH_SCALE_TABLES,
        ClickHouseClient,
        create_clickhouse_schema,
        get_clickhouse_client,
    )
    from backend.high_scale.archive import ClickHouseBatchAdapter, HighScaleBatch, install_clickhouse_schema
    from backend.high_scale.ingest_controller.service import AggregateBatchAdapter, compute_dimension_counts
    from backend.high_scale.network import build_network_projection_rows
    from backend.high_scale.origin import build_origin_projection_rows
    from backend.high_scale.performance import build_performance_projection_rows
    from backend.high_scale.query import _normalize_serving_fields
    from backend.high_scale.security import build_security_projection_rows

    os.environ.setdefault("CLICKHOUSE_ENABLED", "true")
    os.environ.setdefault("CLICKHOUSE_HOST", "localhost")
    os.environ.setdefault("CLICKHOUSE_DATABASE", "default")
    os.environ.setdefault("CLICKHOUSE_USER", "default")
    os.environ.setdefault("CLICKHOUSE_SECURE", "false")

    try:
        client = get_clickhouse_client()
        if client is None:
            from backend.config import load_clickhouse_config

            cfg = load_clickhouse_config()
            if cfg:
                client = ClickHouseClient(cfg)
        if client is None:
            print("ERROR: Could not initialize ClickHouse client.", file=sys.stderr)
            return 1
        client.health()
        install_clickhouse_schema()
        if os.getenv("METADATA_DSN"):
            create_clickhouse_schema(client)
    except Exception as exc:
        print(f"ERROR: ClickHouse initialization failed: {exc}", file=sys.stderr)
        return 1

    service_id = str(src.get("service_id", "default_service"))
    if clean:
        for tbl in (*sorted(CLICKHOUSE_HIGH_SCALE_TABLES), "request_aggregates_1h"):
            try:
                client.execute(
                    f"ALTER TABLE `{tbl}` DELETE WHERE service_id = {{service_id:String}} SETTINGS mutations_sync = 1",
                    {"service_id": service_id},
                )
            except Exception:
                pass

    start_ms, end_ms = int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)
    rng = np.random.default_rng(seed)
    adapter = ClickHouseBatchAdapter(client)
    agg_adapter = AggregateBatchAdapter(client)
    rows_remaining, batch_idx = rows, 0

    while rows_remaining > 0:
        n = min(batch_size, rows_remaining)
        cols = generate_columns(n, start_ms, end_ms, scenario, rng)
        cols_py = {k: cols[k].tolist() if hasattr(cols[k], "tolist") else cols[k] for k in cols}
        batch_uid = uuid4().hex[:8]
        ts_list = cols_py["timestamp"]
        batch_rows = []
        for i in range(n):
            row_dict = {k: cols_py[k][i] for k in cols_py if k != "_source_file"}
            row_dict["timestamp"] = datetime.fromtimestamp(ts_list[i] / 1_000_000, tz=UTC).isoformat()
            row_dict["event_id"] = f"syn_{batch_idx}_{i}_{batch_uid}"
            row_dict["source_object_key"] = f"synthetic://{service_id}/{batch_idx}"
            row_dict["source_object_version"] = "1"
            row_dict["line_ordinal"] = i
            row_dict["transform_version"] = "v1"
            row_dict["client_ip"] = str(row_dict.get("ip", ""))
            _normalize_serving_fields(row_dict, "request")
            batch_rows.append(row_dict)

        batch_id = f"batch_{service_id}_{batch_idx}_{batch_uid}"
        event_tuple = tuple(batch_rows)
        adapter.insert(
            HighScaleBatch(batch_id=batch_id, service_id=service_id, domain="request", generation="1", rows=event_tuple)
        )
        counts = tuple(r for r in compute_dimension_counts("request", event_tuple) if r.get("value") != "")
        if counts:
            agg_adapter.insert(
                HighScaleBatch(f"{batch_id}:request_aggregate", service_id, "request_aggregate", "1", counts)
            )
        origin_proj = build_origin_projection_rows(event_tuple)
        for sub_domain, proj_rows in (
            ("origin_summary", origin_proj.summary_rows),
            ("origin_dimensions", origin_proj.dimension_rows),
        ):
            if proj_rows:
                agg_adapter.insert(HighScaleBatch(f"{batch_id}:{sub_domain}", service_id, sub_domain, "1", proj_rows))
        perf_proj = build_performance_projection_rows(event_tuple)
        for sub_domain, proj_rows in (
            ("performance_dimensions", perf_proj.dimension_rows),
            ("performance_summary", perf_proj.summary_rows),
            ("performance_scatter", perf_proj.scatter_rows),
        ):
            if proj_rows:
                agg_adapter.insert(HighScaleBatch(f"{batch_id}:{sub_domain}", service_id, sub_domain, "1", proj_rows))
        sec_proj = build_security_projection_rows(event_tuple)
        if sec_proj.dimension_rows:
            agg_adapter.insert(
                HighScaleBatch(
                    f"{batch_id}:security_dimensions", service_id, "security_dimensions", "1", sec_proj.dimension_rows
                )
            )
        net_proj = build_network_projection_rows(event_tuple)
        if net_proj.dimension_rows:
            agg_adapter.insert(
                HighScaleBatch(
                    f"{batch_id}:network_dimensions", service_id, "network_dimensions", "1", net_proj.dimension_rows
                )
            )

        rows_remaining -= n
        batch_idx += 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="Path to E2E service config JSON file.")
    parser.add_argument(
        "--scenario",
        choices=["diurnal", "ddos-spike", "origin-5xx-outage", "bot-scrape", "slow-network"],
        default="diurnal",
        help="Synthetic traffic pattern scenario.",
    )
    parser.add_argument("--rows", type=int, default=750, help="Total rows to seed (default: 750).")
    parser.add_argument("--span-hours", type=int, default=36, help="Window span in hours (default: 36).")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed for reproducibility.")
    parser.add_argument("--clean", action="store_true", help="Purge existing buffer/ClickHouse rows before seeding.")
    parser.add_argument("--with-clickhouse", action="store_true", help="Also seed ClickHouse fixture serving tables.")
    args = parser.parse_args(argv)

    if args.rows < 0:
        parser.error(f"rows must be >= 0 (got {args.rows})")

    with closing_pg_pool():
        if os.getenv("METADATA_DSN"):
            ensure_pg_schema()
        with open(args.config, encoding="utf-8") as fh:
            src = json.load(fh)
        if os.getenv("METADATA_DSN") and isinstance(src, dict):
            sid = str(src.get("service_id") or Path(args.config).stem)
            src.setdefault("service_id", sid)
            save_config(sid, src)
        elif not isinstance(src, dict):
            configs = list_configs()
            src = load_config(configs[0]["service_id"]) if configs else None
        if not src:
            print(f"ERROR: Could not load configuration from {args.config}", file=sys.stderr)
            return 2

        end_dt = datetime.now(UTC)
        start_dt = end_dt - timedelta(hours=args.span_hours)
        res = seed_local_buffer(
            src,
            scenario=args.scenario,
            rows=args.rows,
            start_dt=start_dt,
            end_dt=end_dt,
            seed=args.seed,
            clean=args.clean,
        )
        if res == 0 and args.with_clickhouse:
            res = seed_clickhouse(
                src,
                scenario=args.scenario,
                rows=args.rows,
                start_dt=start_dt,
                end_dt=end_dt,
                seed=args.seed,
                clean=args.clean,
            )
        return res


if __name__ == "__main__":
    sys.exit(main())
