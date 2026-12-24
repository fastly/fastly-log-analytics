"""Transform rt.fastly.com JSON into SSE metrics_tick payloads and coordinate
background real-time polling via ``RealtimePoller`` / ``RealtimeMetricsPublisher``.
"""

from __future__ import annotations

import logging
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

import httpx

from backend.core.cache_state import ratio
from backend.core.retry import retry_call
from backend.utils.http import make_client

logger = logging.getLogger(__name__)

_RT_SOURCES = {
    "total_requests": "requests",
    "total_hits": "hits",
    "total_miss": "miss",
    "total_pass": "pass",
    "origin_requests_per_second": "miss",
    "shield_requests": "shield",
    "pass_requests": "pass",
    "synth_requests": "synth",
    "hit_latency_ms": "hit_time",
    "miss_latency_ms": "miss_time",
    "pass_latency_ms": "pass_time",
    "ddos_detect": "ddos_protection_requests_detect_count",
    "ddos_mitigate": "ddos_protection_requests_mitigate_count",
    "request_collapse_usable": "request_collapse_usable_count",
    "request_collapse_unusable": "request_collapse_unusable_count",
    "bot_detected": "bot_edge_requests_detected_count",
    "bot_verified": "bot_edge_requests_verified_count",
    "bot_ai_crawlers": "bot_edge_requests_ai_crawler_count",
    "compute_exec_time_ms": "compute_execution_time_ms",
    "compute_req_time_ms": "compute_request_time_ms",
    "compute_resource_exceeded": "compute_resource_limit_exceeded",
    **{f"vcl_{sub}_count": f"{sub}_sub_count" for sub in ("recv", "fetch", "deliver", "error")},
    **{f"vcl_{sub}_time_ms": f"{sub}_sub_time" for sub in ("recv", "fetch", "deliver", "error")},
}


def transform_single_second(data_point: dict, timestamp: str) -> dict:
    """Transform one entry from the RT API ``Data[]`` array into a ``metrics_tick`` payload.

    Used during backfill to publish individual per-second ticks rather than
    aggregating an entire 120-entry response into one combined tick.
    """
    tick = transform_rt_response({"Data": [data_point], "Timestamp": 0, "AggregateDelay": 0})
    tick["timestamp"] = timestamp
    return tick


def _hit_ratio(hits: int, misses: int, complete: bool) -> float | None:
    value = ratio("hit_ratio", {"hit": hits, "miss": misses}) if complete else None
    return round(value, 4) if value is not None else None


def transform_rt_response(rt_json: dict) -> dict:
    """Aggregate a rt.fastly.com response into a ``metrics_tick`` payload.

    The RT API returns ``{"Data": [...], "Timestamp": ..., "AggregateDelay": ...}``.
    Each ``Data`` entry contains per-second counters. We sum/average them
    into a single SSE payload the frontend can render directly.
    """
    data_points = rt_json.get("Data") or []
    n = len(data_points) or 1

    total_requests = 0
    total_errors = 0
    total_hits = 0
    total_miss = 0
    total_pass = 0
    total_synth = 0
    total_bandwidth = 0
    total_shield = 0
    total_waf_blocked = 0
    total_waf_logged = 0
    total_waf_passed = 0
    total_bereq_bytes = 0
    status_breakdown: dict[str, int] = {}
    pop_counters: dict[str, dict[str, int]] = {}
    incomplete_cache: set[str] = set()
    missing_errors: set[str] = set()
    aggregates: list[dict] = []

    total_origin_offload = 0.0

    sum_hit_time = 0.0
    sum_miss_time = 0.0
    sum_pass_time = 0.0

    total_http2 = 0
    total_http3 = 0
    total_ipv6 = 0
    total_tls_v12 = 0
    total_tls_v13 = 0

    total_ddos_action_blackhole = 0
    total_ddos_action_tarpit = 0
    total_ddos_action_close = 0
    total_ddos_action_downgrade = 0
    total_ddos_detect = 0
    total_ddos_mitigate = 0

    _status_codes = (200, 204, 301, 302, 304, 400, 401, 403, 404, 429, 500, 502, 503, 504)
    status_detail: dict[str, int] = {}

    _obj_size_keys = ("1k", "10k", "100k", "1m", "10m", "100m", "1g", "other")
    object_size_distribution: dict[str, int] = {}

    total_origin_fetches = 0
    total_origin_revalidations = 0
    total_origin_cache_fetches = 0

    total_shield_hit_requests = 0
    total_shield_miss_requests = 0
    total_shield_revalidations = 0
    total_shield_fetch_body_bytes = 0

    total_request_collapse_usable = 0
    total_request_collapse_unusable = 0

    total_segblock_origin = 0
    total_segblock_shield = 0

    total_bot_challenge_starts = 0
    total_bot_challenges_issued = 0
    total_bot_challenges_succeeded = 0
    total_bot_challenges_failed = 0
    total_bot_detected = 0
    total_bot_verified = 0
    total_bot_ai_crawlers = 0

    sum_compute_exec_time = 0.0
    sum_compute_req_time = 0.0
    total_compute_ram = 0
    total_compute_bereq_errors = 0
    total_compute_guest_errors = 0
    total_compute_resource_exceeded = 0

    total_restarts = 0
    total_recv_sub_count = 0
    sum_recv_sub_time = 0.0
    total_fetch_sub_count = 0
    sum_fetch_sub_time = 0.0
    total_deliver_sub_count = 0
    sum_deliver_sub_time = 0.0
    total_error_sub_count = 0
    sum_error_sub_time = 0.0

    miss_histogram: dict[str, int] = {}

    for point in data_points:
        dc_data = point.get("datacenter", {})
        if isinstance(dc_data, dict) and dc_data:
            for pop_name, pop_stats in dc_data.items():
                if not isinstance(pop_stats, dict):
                    continue
                pop_reqs = int(pop_stats.get("requests") or 0)
                if pop_reqs > 0:
                    if pop_stats.get("hits") is None or pop_stats.get("miss") is None:
                        incomplete_cache.add(pop_name)
                    if pop_stats.get("status_5xx") is None:
                        missing_errors.add(pop_name)
                    existing = pop_counters.get(pop_name, {"requests": 0, "errors": 0, "hits": 0, "miss": 0})
                    existing["requests"] = existing["requests"] + pop_reqs
                    existing["errors"] += int(pop_stats.get("status_5xx") or 0)
                    existing["hits"] += int(pop_stats.get("hits") or 0)
                    existing["miss"] += int(pop_stats.get("miss") or 0)
                    pop_counters[pop_name] = existing

        agg = point.get("aggregated") or dc_data
        if isinstance(agg, dict):
            if "all" in agg:
                agg = agg["all"]
            elif not any(k in agg for k in ("requests", "status_2xx")):
                first: dict = next(iter(agg.values()), {})
                if isinstance(first, dict):
                    agg = first

        agg = {k: v for k, v in agg.items() if v is not None}
        aggregates.append(agg)
        requests = int(agg.get("requests", 0))
        total_requests += requests
        total_errors += int(agg.get("status_5xx", 0)) + int(agg.get("status_4xx", 0))
        total_hits += int(agg.get("hits", 0))
        total_miss += int(agg.get("miss", 0))
        total_pass += int(agg.get("pass", 0))
        total_synth += int(agg.get("synth", 0))
        total_bandwidth += int(agg.get("resp_body_bytes", 0)) + int(agg.get("resp_header_bytes", 0))
        total_shield += int(agg.get("shield", 0))
        total_waf_blocked += int(agg.get("waf_blocked", 0))
        total_waf_logged += int(agg.get("waf_logged", 0))
        total_waf_passed += int(agg.get("waf_passed", 0))
        total_bereq_bytes += int(agg.get("bereq_header_bytes", 0)) + int(agg.get("bereq_body_bytes", 0))

        total_origin_offload += float(agg.get("origin_offload", 0))

        sum_hit_time += float(agg.get("hit_time", 0))
        sum_miss_time += float(agg.get("miss_time", 0))
        sum_pass_time += float(agg.get("pass_time", 0))

        total_http2 += int(agg.get("http2", 0))
        total_http3 += int(agg.get("http3", 0))
        total_ipv6 += int(agg.get("ipv6", 0))
        total_tls_v12 += int(agg.get("tls_v12", 0))
        total_tls_v13 += int(agg.get("tls_v13", 0))

        total_ddos_action_blackhole += int(agg.get("ddos_action_blackhole", 0))
        total_ddos_action_tarpit += int(agg.get("ddos_action_tarpit", 0))
        total_ddos_action_close += int(agg.get("ddos_action_close", 0))
        total_ddos_action_downgrade += int(agg.get("ddos_action_downgrade", 0))
        total_ddos_detect += int(agg.get("ddos_protection_requests_detect_count", 0))
        total_ddos_mitigate += int(agg.get("ddos_protection_requests_mitigate_count", 0))

        for code in _status_codes:
            count = int(agg.get(f"status_{code}", 0))
            if count:
                key = str(code)
                status_detail[key] = status_detail.get(key, 0) + count

        for size_key in _obj_size_keys:
            count = int(agg.get(f"object_size_{size_key}", 0))
            if count:
                object_size_distribution[size_key] = object_size_distribution.get(size_key, 0) + count

        total_origin_fetches += int(agg.get("origin_fetches", 0))
        total_origin_revalidations += int(agg.get("origin_revalidations", 0))
        total_origin_cache_fetches += int(agg.get("origin_cache_fetches", 0))

        total_shield_hit_requests += int(agg.get("shield_hit_requests", 0))
        total_shield_miss_requests += int(agg.get("shield_miss_requests", 0))
        total_shield_revalidations += int(agg.get("shield_revalidations", 0))
        total_shield_fetch_body_bytes += int(agg.get("shield_fetch_body_bytes", 0))

        total_request_collapse_usable += int(agg.get("request_collapse_usable_count", 0))
        total_request_collapse_unusable += int(agg.get("request_collapse_unusable_count", 0))

        total_segblock_origin += int(agg.get("segblock_origin_fetches", 0))
        total_segblock_shield += int(agg.get("segblock_shield_fetches", 0))

        total_bot_challenge_starts += int(agg.get("bot_challenge_starts", 0))
        total_bot_challenges_issued += int(agg.get("bot_challenges_issued", 0))
        total_bot_challenges_succeeded += int(agg.get("bot_challenges_succeeded", 0))
        total_bot_challenges_failed += int(agg.get("bot_challenges_failed", 0))
        total_bot_detected += int(agg.get("bot_edge_requests_detected_count", 0))
        total_bot_verified += int(agg.get("bot_edge_requests_verified_count", 0))
        total_bot_ai_crawlers += int(agg.get("bot_edge_requests_ai_crawler_count", 0))

        sum_compute_exec_time += float(agg.get("compute_execution_time_ms", 0))
        sum_compute_req_time += float(agg.get("compute_request_time_ms", 0))
        total_compute_ram += int(agg.get("compute_ram_used", 0))
        total_compute_bereq_errors += int(agg.get("compute_bereq_errors", 0))
        total_compute_guest_errors += int(agg.get("compute_guest_errors", 0))
        total_compute_resource_exceeded += int(agg.get("compute_resource_limit_exceeded", 0))

        total_restarts += int(agg.get("restarts", 0))
        total_recv_sub_count += int(agg.get("recv_sub_count", 0))
        sum_recv_sub_time += float(agg.get("recv_sub_time", 0))
        total_fetch_sub_count += int(agg.get("fetch_sub_count", 0))
        sum_fetch_sub_time += float(agg.get("fetch_sub_time", 0))
        total_deliver_sub_count += int(agg.get("deliver_sub_count", 0))
        sum_deliver_sub_time += float(agg.get("deliver_sub_time", 0))
        total_error_sub_count += int(agg.get("error_sub_count", 0))
        sum_error_sub_time += float(agg.get("error_sub_time", 0))

        point_hist = agg.get("miss_histogram")
        if isinstance(point_hist, dict):
            for bucket, count in point_hist.items():
                miss_histogram[bucket] = miss_histogram.get(bucket, 0) + int(count)

        for code_key in ("status_1xx", "status_2xx", "status_3xx", "status_4xx", "status_5xx"):
            count = int(agg.get(code_key, 0))
            if count:
                status_breakdown[code_key] = status_breakdown.get(code_key, 0) + count

    def measured(*keys: str) -> bool:
        return bool(aggregates) and all(key in agg for agg in aggregates for key in keys)

    cache_hit_ratio = _hit_ratio(total_hits, total_miss, measured("hits", "miss"))
    error_rate = (
        round(total_errors / total_requests, 4)
        if total_requests > 0 and measured("requests", "status_4xx", "status_5xx")
        else None
    )
    shield_hit_ratio = _hit_ratio(
        total_shield_hit_requests, total_shield_miss_requests, measured("shield_hit_requests", "shield_miss_requests")
    )

    degraded_pops = [
        name
        for name, c in pop_counters.items()
        if c["errors"] > 0 and c["requests"] > 0 and c["errors"] / c["requests"] > 0.05
    ]

    estimated_cost = (total_requests / 10_000) * 0.008 + (total_bandwidth / 1_000_000_000) * 0.08

    origin_offload = round(total_origin_offload / n, 4)

    hit_latency_ms = round((sum_hit_time / n) * 1000, 2)
    miss_latency_ms = round((sum_miss_time / n) * 1000, 2)
    pass_latency_ms = round((sum_pass_time / n) * 1000, 2)

    if total_requests > 0:
        h2_pct = round(total_http2 / total_requests * 100, 2)
        h3_pct = round(total_http3 / total_requests * 100, 2)
        ipv6_pct = round(total_ipv6 / total_requests * 100, 2)
        tls12_pct = round(total_tls_v12 / total_requests * 100, 2)
        tls13_pct = round(total_tls_v13 / total_requests * 100, 2)
    else:
        h2_pct = h3_pct = ipv6_pct = tls12_pct = tls13_pct = 0.0

    compute_exec_time_ms = round(sum_compute_exec_time / n, 2)
    compute_req_time_ms = round(sum_compute_req_time / n, 2)
    compute_ram_avg = round(total_compute_ram / n)

    vcl_recv_time_ms = round((sum_recv_sub_time / n) / 1_000_000, 2)
    vcl_fetch_time_ms = round((sum_fetch_sub_time / n) / 1_000_000, 2)
    vcl_deliver_time_ms = round((sum_deliver_sub_time / n) / 1_000_000, 2)
    vcl_error_time_ms = round((sum_error_sub_time / n) / 1_000_000, 2)

    top_pops = sorted(
        [
            {
                "name": name,
                "requests": c["requests"],
                "errors": c["errors"],
                "hits": c.get("hits", 0),
                "miss": c.get("miss", 0),
                "hit_ratio": _hit_ratio(c["hits"], c["miss"], name not in incomplete_cache),
                "error_rate": round(c["errors"] / c["requests"], 4) if name not in missing_errors else None,
            }
            for name, c in pop_counters.items()
        ],
        key=lambda p: cast(int, p["requests"]),
        reverse=True,
    )[:15]

    all_pops = {name: {"r": c["requests"], "e": c["errors"]} for name, c in pop_counters.items() if c["requests"] > 0}

    payload: dict[str, Any] = {
        "event": "metrics_tick",
        "event_schema_version": 2,
        "timestamp": datetime.now(UTC).isoformat(),
        "status": "ok",
        "data": {
            "requests_per_second": round(total_requests / n, 2) if measured("requests") else None,
            "error_rate": error_rate,
            "cache_hit_ratio": cache_hit_ratio,
            "bandwidth_mbps": round((total_bandwidth / n) * 8 / 1_000_000, 3)
            if measured("resp_body_bytes", "resp_header_bytes")
            else None,
            "total_requests": total_requests,
            "total_hits": total_hits,
            "total_miss": total_miss,
            "total_pass": total_pass,
            "total_errors": total_errors,
            "status_breakdown": status_breakdown,
            "estimated_cost_usd": round(estimated_cost, 6),
            "origin_requests_per_second": round(total_miss / n, 2),
            "origin_bandwidth_mbps": round((total_bereq_bytes / n) * 8 / 1_000_000, 3),
            "shield_requests": total_shield,
            "shield_hit_ratio": shield_hit_ratio,
            "pass_requests": total_pass,
            "synth_requests": total_synth,
            "waf_blocked": total_waf_blocked,
            "waf_logged": total_waf_logged,
            "waf_passed": total_waf_passed,
            "pop_count": len(pop_counters),
            "degraded_pops": degraded_pops,
            "origin_offload": origin_offload,
            "hit_latency_ms": hit_latency_ms,
            "miss_latency_ms": miss_latency_ms,
            "pass_latency_ms": pass_latency_ms,
            "http2": total_http2,
            "http3": total_http3,
            "ipv6": total_ipv6,
            "tls_v12": total_tls_v12,
            "tls_v13": total_tls_v13,
            "h2_pct": h2_pct,
            "h3_pct": h3_pct,
            "ipv6_pct": ipv6_pct,
            "tls12_pct": tls12_pct,
            "tls13_pct": tls13_pct,
            "ddos_action_blackhole": total_ddos_action_blackhole,
            "ddos_action_tarpit": total_ddos_action_tarpit,
            "ddos_action_close": total_ddos_action_close,
            "ddos_action_downgrade": total_ddos_action_downgrade,
            "ddos_detect": total_ddos_detect,
            "ddos_mitigate": total_ddos_mitigate,
            "status_detail": status_detail,
            "object_size_distribution": object_size_distribution,
            "origin_fetches": total_origin_fetches,
            "origin_revalidations": total_origin_revalidations,
            "origin_cache_fetches": total_origin_cache_fetches,
            "shield_hit_requests": total_shield_hit_requests,
            "shield_miss_requests": total_shield_miss_requests,
            "shield_revalidations": total_shield_revalidations,
            "shield_fetch_body_bytes": total_shield_fetch_body_bytes,
            "request_collapse_usable": total_request_collapse_usable,
            "request_collapse_unusable": total_request_collapse_unusable,
            "segblock_origin_fetches": total_segblock_origin,
            "segblock_shield_fetches": total_segblock_shield,
            "bot_challenge_starts": total_bot_challenge_starts,
            "bot_challenges_issued": total_bot_challenges_issued,
            "bot_challenges_succeeded": total_bot_challenges_succeeded,
            "bot_challenges_failed": total_bot_challenges_failed,
            "bot_detected": total_bot_detected,
            "bot_verified": total_bot_verified,
            "bot_ai_crawlers": total_bot_ai_crawlers,
            "compute_exec_time_ms": compute_exec_time_ms,
            "compute_req_time_ms": compute_req_time_ms,
            "compute_ram_used": compute_ram_avg,
            "compute_bereq_errors": total_compute_bereq_errors,
            "compute_guest_errors": total_compute_guest_errors,
            "compute_resource_exceeded": total_compute_resource_exceeded,
            "restarts": total_restarts,
            "vcl_recv_count": total_recv_sub_count,
            "vcl_recv_time_ms": vcl_recv_time_ms,
            "vcl_fetch_count": total_fetch_sub_count,
            "vcl_fetch_time_ms": vcl_fetch_time_ms,
            "vcl_deliver_count": total_deliver_sub_count,
            "vcl_deliver_time_ms": vcl_deliver_time_ms,
            "vcl_error_count": total_error_sub_count,
            "vcl_error_time_ms": vcl_error_time_ms,
            "miss_histogram": miss_histogram,
            "top_pops": top_pops,
            "all_pops": all_pops,
        },
        "aggregate_delay": rt_json.get("AggregateDelay", 0),
    }

    # A zero accumulator is not evidence that Fastly reported the counter.
    available = {
        "requests_per_second": True,
        "error_rate": True,
        "cache_hit_ratio": True,
        "shield_hit_ratio": True,
        "bandwidth_mbps": True,
        "total_errors": measured("status_4xx", "status_5xx"),
        "status_breakdown": measured("status_4xx", "status_5xx"),
        "status_detail": any(measured(f"status_{code}") for code in _status_codes),
        "object_size_distribution": any(measured(f"object_size_{key}") for key in _obj_size_keys),
        "estimated_cost_usd": measured("requests", "resp_body_bytes", "resp_header_bytes"),
        "origin_bandwidth_mbps": measured("bereq_body_bytes", "bereq_header_bytes"),
        "pop_count": bool(data_points),
        "degraded_pops": bool(data_points) and not missing_errors and bool(pop_counters or not total_requests),
        "top_pops": bool(data_points),
        "all_pops": bool(data_points),
        "h2_pct": total_requests > 0 and measured("requests", "http2"),
        "h3_pct": total_requests > 0 and measured("requests", "http3"),
        "ipv6_pct": total_requests > 0 and measured("requests", "ipv6"),
        "tls12_pct": total_requests > 0 and measured("requests", "tls_v12"),
        "tls13_pct": total_requests > 0 and measured("requests", "tls_v13"),
    }
    data = payload["data"]
    for key in tuple(data):
        if not (available[key] if key in available else measured(_RT_SOURCES.get(key, key))):
            del data[key]
    return payload


def gap_tick_payload(ts: int = 0) -> dict:
    """Empty tick emitted when the rt.fastly.com long-poll hasn't
    responded within 1 second.  Keeps the SSE cadence at 1 tick/s so the
    frontend chart scrolls smoothly even during low-traffic lulls."""
    payload = transform_rt_response({"Data": [], "Timestamp": ts, "AggregateDelay": 0})
    if ts > 0:
        payload["timestamp"] = datetime.fromtimestamp(ts, tz=UTC).isoformat()
    return payload


def error_tick_payload(last_good: dict | None = None) -> dict:
    """Return an error-state tick when the RT API is unreachable.

    Carries the last-known-good data (if any) so the frontend can dim
    values rather than showing blanks.
    """
    fallback_data = {
        "requests_per_second": None,
        "error_rate": None,
        "cache_hit_ratio": None,
        "bandwidth_mbps": None,
    }
    if last_good and "data" in last_good:
        fallback_data = last_good["data"]

    return {
        "event": "metrics_tick",
        "event_schema_version": 1,
        "timestamp": datetime.now(UTC).isoformat(),
        "status": "rt_down",
        "data": fallback_data,
        "aggregate_delay": 0,
    }


from backend.config import SSE_BACKPLANE
from backend.ingest_status import _InProcessPublisher

BUFFER_SIZE = 120


class RealtimeMetricsPublisher(_InProcessPublisher):
    """In-process pub/sub hub for real-time Fastly metrics."""

    publisher: Any = None

    def __init__(self, history_ttl_seconds: float = 15.0) -> None:
        super().__init__(replay_size=BUFFER_SIZE)
        self._history_ttl_seconds = history_ttl_seconds
        self._last_publish_mono: dict[str, float] = {}

    def publish(self, service_id: str, payload: dict) -> None:
        with self._lock:
            self._last_publish_mono[service_id] = time.monotonic()
        super().publish(service_id, payload)

    def clear_history(self, service_id: str) -> None:
        with self._lock:
            self._replay.pop(service_id, None)
            self._last_publish_mono.pop(service_id, None)

    def get_recent_ticks(self, service_id: str, count: int = 60) -> list[dict]:
        with self._lock:
            last_mono = self._last_publish_mono.get(service_id)
            if (
                last_mono is not None
                and self._history_ttl_seconds > 0
                and (time.monotonic() - last_mono) > self._history_ttl_seconds
            ):
                self._replay.pop(service_id, None)
                self._last_publish_mono.pop(service_id, None)
                return []
            buf = self._replay.get(service_id)
            if not buf:
                return []
            return list(buf)[-count:]


if SSE_BACKPLANE == "valkey":
    from backend.utils.telemetry import ValkeyPublisher

    publisher: ValkeyPublisher | RealtimeMetricsPublisher = ValkeyPublisher(
        "realtime", history_size=BUFFER_SIZE, history_ttl_seconds=15
    )
    setattr(publisher, "publisher", None)
else:
    publisher = RealtimeMetricsPublisher()


RT_BASE = "https://rt.fastly.com"
POLL_INTERVAL = 1
IDLE_GRACE_CYCLES = 15

_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

LONGPOLL_READ_TIMEOUT = 1.2


class _LongPollTimeout(Exception):
    """rt.fastly.com /ts/ endpoint didn't respond within LONGPOLL_READ_TIMEOUT."""


def _retry_sleep(seconds: float) -> None:
    time.sleep(seconds)


def _is_retryable_fetch_error(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in _RETRYABLE_STATUS
    return isinstance(exc, httpx.TransportError)


@dataclass
class _ServiceState:
    cursor: int = 0
    thread: threading.Thread | None = None
    last_error: str | None = None
    last_good: dict[str, Any] | None = None
    stop_event: threading.Event = field(default_factory=threading.Event)


class RealtimePoller:
    def __init__(self) -> None:
        self._services: dict[str, _ServiceState] = {}
        self._lock = threading.Lock()

    def ensure_polling(self, service_id: str) -> None:
        with self._lock:
            state = self._services.get(service_id)
            if state and state.thread and state.thread.is_alive():
                return
            if state is None:
                state = _ServiceState()
                self._services[service_id] = state
            else:
                state.stop_event.clear()
            t = threading.Thread(
                target=self._poll_loop,
                args=(service_id, state),
                daemon=True,
                name=f"rt-poller-{service_id[:8]}",
            )
            state.thread = t
            t.start()

    def _poll_loop(self, service_id: str, state: _ServiceState) -> None:
        idle_cycles = 0
        session = make_client()

        redis_client: Any = None
        pod_id = ""
        from backend.config import SSE_BACKPLANE

        if SSE_BACKPLANE == "valkey":
            import uuid

            from redis import Redis

            from backend.config import valkey_url

            broker_url = valkey_url("redis://localhost:6379/0")
            redis_client = Redis.from_url(broker_url, decode_responses=True)
            pod_id = str(uuid.uuid4())

        try:
            while not state.stop_event.is_set():
                t0 = time.monotonic()
                try:
                    if publisher.subscriber_count(service_id) == 0:
                        idle_cycles += 1
                        if idle_cycles > IDLE_GRACE_CYCLES:
                            with self._lock:
                                if publisher.subscriber_count(service_id) == 0:
                                    logger.debug("RT poller suspending for %s (no subscribers)", service_id)
                                    state.cursor = 0
                                    state.last_good = None
                                    if hasattr(publisher, "clear_history"):
                                        publisher.clear_history(service_id)
                                    state.thread = None
                                    return
                                idle_cycles = 0
                    else:
                        idle_cycles = 0

                    is_leader = True
                    if redis_client:
                        lock_key = f"sse:rt-poller-lock:{service_id}"
                        extended = redis_client.eval(
                            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                            "  return redis.call('set', KEYS[1], ARGV[1], 'EX', ARGV[2], 'XX') "
                            "else return false end",
                            1,
                            lock_key,
                            pod_id,
                            "15",
                        )
                        if not extended:
                            is_leader = bool(redis_client.set(lock_key, pod_id, ex=15, nx=True))

                    if not is_leader:
                        pass
                    else:
                        is_backfill = state.cursor == 0
                        rt_json = self._fetch_realtime(session, service_id, state.cursor)
                        if rt_json is not None:
                            state.cursor = rt_json.get("Timestamp", state.cursor)
                            data_points = rt_json.get("Data") or []
                            if len(data_points) > 1:
                                base_ts = state.cursor - len(data_points)
                                for i, point in enumerate(data_points):
                                    ts = datetime.fromtimestamp(base_ts + i, tz=UTC).isoformat()
                                    tick = transform_single_second(point, ts)
                                    publisher.publish(service_id, tick)
                                state.last_good = tick
                            elif len(data_points) == 1:
                                tick = transform_rt_response(rt_json)
                                if state.cursor > 0:
                                    tick["timestamp"] = datetime.fromtimestamp(
                                        max(0, state.cursor - 1), tz=UTC
                                    ).isoformat()
                                state.last_good = tick
                                publisher.publish(service_id, tick)
                            elif not is_backfill:
                                publisher.publish(service_id, gap_tick_payload(state.cursor))
                            state.last_error = None
                        else:
                            tick = error_tick_payload(state.last_good)
                            publisher.publish(service_id, tick)

                except _LongPollTimeout:
                    publisher.publish(service_id, gap_tick_payload())

                except Exception as exc:
                    state.last_error = str(exc)
                    logger.warning("RT poll error for %s: %s", service_id, exc)
                    tick = error_tick_payload(state.last_good)
                    publisher.publish(service_id, tick)

                elapsed = time.monotonic() - t0
                remaining = max(0, POLL_INTERVAL - elapsed)
                if remaining > 0:
                    state.stop_event.wait(timeout=remaining)
        finally:
            session.close()
            if redis_client:
                redis_client.close()

    def _fetch_realtime(self, session: httpx.Client, service_id: str, cursor: int) -> dict[str, Any] | None:
        from backend import config

        api_key = config.get_fastly_api_key(service_id)
        fastly_service_id = config.get_fastly_service_id(service_id)
        if not api_key or not fastly_service_id:
            return None

        if cursor == 0:
            path = f"/v1/channel/{fastly_service_id}/ts/h/limit/120"
        else:
            path = f"/v1/channel/{fastly_service_id}/ts/{cursor}"

        url = RT_BASE + path
        headers = {"Fastly-Key": api_key}
        is_longpoll = cursor != 0
        timeout = httpx.Timeout(10.0, connect=3.0, read=LONGPOLL_READ_TIMEOUT) if is_longpoll else httpx.Timeout(10.0)

        def _attempt() -> dict[str, Any]:
            try:
                resp = session.get(url, headers=headers, timeout=timeout)
            except httpx.ReadTimeout:
                if is_longpoll:
                    raise _LongPollTimeout from None
                raise
            resp.raise_for_status()
            return cast(dict[str, Any], resp.json())

        return retry_call(
            _attempt,
            retry_on=_is_retryable_fetch_error,
            attempts=3,
            base_delay=1.0,
            multiplier=2.0,
            max_delay=4.0,
            sleep=_retry_sleep,
        )

    def __getattr__(self, name: str) -> Any:
        if name == "poller":
            return self
        return getattr(sys.modules[__name__], name)

    def __setattr__(self, name: str, value: Any) -> None:
        object.__setattr__(self, name, value)
        if name not in ("_services", "_lock", "poller") and name in sys.modules[__name__].__dict__:
            setattr(sys.modules[__name__], name, value)


poller = RealtimePoller()
poller.__dict__.update({k: v for k, v in sys.modules[__name__].__dict__.items() if not k.startswith("__")})
poller.__dict__["poller"] = poller
poller.__dict__["RealtimePoller"] = RealtimePoller
